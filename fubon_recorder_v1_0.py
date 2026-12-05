# -*- coding: utf-8 -*-
"""
fubon_recorder.py - 富邦行情唯讀錄製工具

用途
----
為回測累積「依時間點重現當下行情」的原始資料，方案見 docs/plans/fubon-recording-plan.md：

1. intraday：08:25 啟動。WebSocket 錄前一交易日成交值前 500 檔的五檔 books，以及加權、
   櫃買指數；09:00 起每 30 秒抓一次全市場快照；13:35 結束。
2. backfill：14:40 起補抓全市場 ticker、收盤 quote 與逐筆成交。依每檔完成紀錄續跑，
   由 timer 多次啟動，重試到隔天 05:30。

檔案邊界
--------
1. 只呼叫行情 API（sdk.marketdata 的 REST 與 WebSocket）以及登入／登出；不碰下單、帳務、
   期權與任何委託回呼。
2. 原始訊息不轉換格式，以 gzip 分批寫入：每批一個 gzip member，中斷只遺失最後一批。
   轉成 `_on_message` record 格式是之後轉換器的工作。
3. 身分證字號、API Key、憑證路徑與憑證密碼只從環境變數讀取，不寫入 stdout、事件紀錄或 manifest。
4. 缺口（斷線、佇列滿、開盤後才訂閱完成）一律寫進原始檔與 manifest，不默默丟資料。
   來源時間只用訊息內的 time，recv／fetched_at 只作診斷。
5. 本工具不屬於 loader 掃描的核心模組前綴，不影響交易系統實際載入的程式。

資料目錄（每次執行各自寫一組檔案，<run> 為啟動時間 HHMMSS）
--------
<root>/YYYY-MM-DD/
  ws_conn<N>_<run>.jsonl.gz       {"recv": ns, "raw": "<原始訊息>"} 或 {"recv": ns, "marker": {...}}
  snapshots_<run>.jsonl.gz        盤中快照原始回應（含開盤前決定訂閱清單用的那一輪）
  universe_<run>.json             當天 books 訂閱清單與來源
  ranking.json                    收盤前最後一輪快照的成交值排名，隔天決定訂閱清單的備援
  events_<kind>_<run>.jsonl       連線、訂閱、錯誤、缺口、日期檢查
  manifest_<kind>_<run>.json      該次執行的摘要與完整性結果
  snapshots_close_<run>.jsonl.gz、tickers_<run>.jsonl.gz、quotes_close_<run>.jsonl.gz、
  rest_trades_<run>.jsonl.gz      收盤後補抓的原始回應
  backfill_state.json             每檔補抓狀態，重試時跳過已核對完成的股票

同一天有多次 intraday 執行（例如當機後重啟）時，各 run 的 manifest 只描述自己的覆蓋範圍，
轉換器要合併各 run 的資料與缺口。

執行環境
--------
需在已安裝 fubon_neo 的 .venv 執行；工作目錄應為 repo 外的錄製專用目錄（SDK 會在工作目錄寫出
含明文憑證的 log/）。憑證由環境變數提供：FUBON_PERSONAL_ID、FUBON_CERT_PATH、
FUBON_CERT_PASSWORD（選填）、FUBON_API_KEY（或 FUBON_PASSWORD）。
    .venv/bin/python fubon_recorder_v1_0.py intraday --root /home/ubuntu/fubon-recorder/data
    .venv/bin/python fubon_recorder_v1_0.py backfill --root /home/ubuntu/fubon-recorder/data

結束代碼：0 正常（含非交易日），2 無法開始（登入失敗等），3 已執行但有缺口或未完成。

CLI
---
python fubon_recorder.py --self-test      # 完全離線，以假的 SDK 跑過盤中錄製與補抓流程
python fubon_recorder.py --self-test --json
"""

# 中文重點更新：首版錄製工具；盤中 2 條 WebSocket 錄 books 與指數、每 30 秒快照，收盤後依每檔完成紀錄補抓逐筆並以 quote.total 核對；缺口寫進原始檔與 manifest。

from __future__ import annotations

import argparse
import fcntl
import functools
import gzip
import json
import os
import queue
import re
import signal
import sys
import tempfile
import threading
import time
import zlib
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple


TAIPEI_TZ = timezone(timedelta(hours=8))
AFTER_HOURS_SERIAL = 99999999
# 盤後定價交易在 14:30 撮合；收盤集合競價（含延後收盤）都早於 14:00。
AFTER_HOURS_START_SECONDS = 14 * 3600
# 14:35 以後補抓當天；在這之前啟動的補抓視為前一天的重試。
BACKFILL_EARLIEST_SECONDS = 14 * 3600 + 35 * 60
# 逐筆在 07:00～08:00 之間換日，重試保留到 05:30，避開 06:00 OvernightTrading collector。
BACKFILL_DEADLINE = (5, 30)
# 富邦文件上限的八成，保留給同帳號其他程式。
BUDGET_PER_MINUTE = {"intraday": 240, "snapshot": 240}
UNIVERSE_PATTERN = re.compile(r"[1-9]\d{3}")
WS_SUBSCRIPTION_CAP = 300
WS_CONNECTIONS = 2
DEFAULT_INDICES = ("IX0001", "IX0043")
DEFAULT_ROOT = "/home/ubuntu/fubon-recorder/data"
PAGE_SIZE = 500
# SDK WebSocket client 的 AuthenticationState.UNAUTHENTICATED。
SDK_AUTH_FAILED = 3
# fugle_marketdata.constants 的 UNAUTHENTICATED_MESSAGE 與 AUTHENTICATION_TIMEOUT_MESSAGE。
SDK_AUTH_ERRORS = ("Invalid authentication credentials", "authentication timeout")
FLUSH_LINES = 20000
EXIT_OK, EXIT_FATAL, EXIT_ISSUES = 0, 2, 3


class CallTimeout(Exception):
    """外部呼叫在時限內沒有回應。"""


class ConnectTimeout(CallTimeout):
    """WebSocket 連線逾時；released 表示 SDK 的空轉等待已結束，可以安全呼叫 disconnect()。"""

    def __init__(self, message: str, *, released: bool) -> None:
        super().__init__(message)
        self.released = released


class RestError(Exception):
    def __init__(self, reason: str, *, status: Optional[int] = None, detail: str = "") -> None:
        super().__init__(f"{reason} status={status} {detail}".strip())
        self.reason = reason
        self.status = status
        self.detail = detail


class DateMismatch(Exception):
    def __init__(self, found: Optional[str], expected: str) -> None:
        super().__init__(f"回應日期 {found} 不是 {expected}")
        self.found = found
        self.expected = expected

    @property
    def rolled_over(self) -> bool:
        return self.found is not None and self.found > self.expected


# =============================================================================
# 共用工具（與 fubon_probe 相同的作法；專案慣例不跨檔 import）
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


def is_after_hours(row: Mapping[str, Any]) -> bool:
    if _to_int(row.get("serial")) == AFTER_HOURS_SERIAL:
        return True
    stamp = _to_int(row.get("time"))
    return stamp is not None and seconds_of_day(stamp) >= AFTER_HOURS_START_SECONDS


def at_time(day: date, hour: int, minute: int) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=TAIPEI_TZ)


def day_bounds_us(day: date) -> Tuple[int, int]:
    start = at_time(day, 0, 0)
    return int(start.timestamp()) * 1_000_000, int((start + timedelta(days=1)).timestamp()) * 1_000_000


def to_ns(moment: datetime) -> int:
    return int(moment.timestamp() * 1_000_000_000)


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
    """SDK 的 requests.get 與 WebSocket connect 都沒有逾時，以 daemon 執行緒包住，逾時即放棄該呼叫。"""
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
        raise CallTimeout(f"{timeout:g} 秒內未回應")
    if "error" in box:
        raise box["error"]
    return box.get("value")


def trade_key(row: Mapping[str, Any]) -> Tuple[Optional[int], Optional[int]]:
    return _to_int(row.get("serial")), _to_int(row.get("time"))


def page_trades(fetch: Callable[[int, int], List[Mapping[str, Any]]], page_size: int, max_pages: int) -> Dict[str, Any]:
    """依 offset 翻頁；以 serial+time 去重，伺服器忽略 offset 時立即停止。"""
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
        if len(data) < page_size:
            stop_reason = "SHORT_PAGE"
            break
        offset += len(data)
    return {"rows": list(rows.values()), "pages": pages, "duplicates": duplicates, "stop_reason": stop_reason}


def trade_check(rows: Sequence[Mapping[str, Any]], quote_total: Mapping[str, Any]) -> Dict[str, Any]:
    """扣掉 14:30 盤後定價後，筆數與成交量都要等於 quote.total（11/25～12/01 實測一致）。"""
    regular = [row for row in rows if not is_after_hours(row)]
    total_tx = _to_int(quote_total.get("transaction"))
    total_volume = _to_int(quote_total.get("tradeVolume"))
    size_regular = sum(_to_int(row.get("size")) or 0 for row in regular)
    return {
        "rows": len(rows),
        "regular_rows": len(regular),
        "after_hours_rows": len(rows) - len(regular),
        "quote_total_transaction": total_tx,
        "quote_total_trade_volume": total_volume,
        "size_sum_regular": size_regular,
        "ok": total_tx is not None and total_volume is not None
              and total_tx == len(regular) and total_volume == size_regular,
    }


def build_universe(snapshot_rows: Sequence[Mapping[str, Any]], limit: int) -> List[str]:
    rows = [row for row in snapshot_rows if UNIVERSE_PATTERN.fullmatch(str(row.get("symbol") or ""))]
    rows.sort(key=lambda row: (-(float(row.get("tradeValue") or 0)), -(float(row.get("tradeVolume") or 0)),
                               str(row.get("symbol"))))
    return list(dict.fromkeys(str(row["symbol"]) for row in rows))[:limit]


def _data_rows(payload: Any) -> List[Mapping[str, Any]]:
    rows = payload.get("data") if isinstance(payload, Mapping) else None
    return [row for row in rows if isinstance(row, Mapping)] if isinstance(rows, list) else []


def plan_connections(symbols: Sequence[str], indices: Sequence[str], *, cap: int = WS_SUBSCRIPTION_CAP,
                     connections: int = WS_CONNECTIONS) -> List[List[Tuple[str, List[str]]]]:
    """指數放第一條；books 平均分到各連線，每條（含指數）不超過 cap。

    訂閱數以「頻道 × 股票」計，每條連線上限 300（11/26 實測）。
    """
    items = [("indices", symbol) for symbol in indices] + [("books", symbol) for symbol in symbols]
    if len(items) > cap * connections:
        raise ValueError(f"訂閱 {len(items)} 個超過 {connections} 條連線 × {cap}")
    sizes = [len(items) // connections + (1 if index < len(items) % connections else 0) for index in range(connections)]
    plans: List[List[Tuple[str, List[str]]]] = []
    start = 0
    for size in sizes:
        grouped: List[Tuple[str, List[str]]] = []
        for channel, symbol in items[start:start + size]:
            if grouped and grouped[-1][0] == channel:
                grouped[-1][1].append(symbol)
            else:
                grouped.append((channel, [symbol]))
        start += size
        if grouped:
            plans.append(grouped)
    return plans


# =============================================================================
# 儲存
# =============================================================================


class GzJsonlWriter:
    """每批寫成一個獨立的 gzip member；程式中途被殺只會遺失最後一批，前面的 member 仍可讀。"""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._file = open(path, "ab")
        self.lines = 0
        self.raw_bytes = 0
        self.file_bytes = 0

    def write_batch(self, lines: Sequence[str]) -> None:
        if not lines:
            return
        data = ("\n".join(lines) + "\n").encode("utf-8")
        compressed = gzip.compress(data, compresslevel=6)
        self._file.write(compressed)
        self._file.flush()
        self.lines += len(lines)
        self.raw_bytes += len(data)
        self.file_bytes += len(compressed)

    def close(self) -> None:
        self._file.close()

    def stats(self) -> Dict[str, Any]:
        ratio = round(self.raw_bytes / self.file_bytes, 2) if self.file_bytes else None
        return {"file": self.path.name, "lines": self.lines, "raw_bytes": self.raw_bytes,
                "file_bytes": self.file_bytes, "compression_ratio": ratio}


def read_gz_lines(path: Path) -> Tuple[List[str], bool]:
    """逐個 member 解壓；最後一個 member 不完整（寫入中被中斷）時回傳 truncated=True，前面的資料照常回傳。"""
    data = Path(path).read_bytes()
    lines: List[str] = []
    while data:
        decoder = zlib.decompressobj(wbits=31)
        try:
            chunk = decoder.decompress(data)
        except zlib.error:
            return lines, True
        if not decoder.eof:
            return lines, True
        lines.extend(chunk.decode("utf-8").splitlines())
        data = decoder.unused_data
    return lines, False


def write_json_atomic(path: Path, payload: Any, scrubber: Scrubber) -> None:
    """先寫暫存檔再改名，讀取端不會看到寫一半的 JSON。"""
    text = json.dumps(scrubber.payload(payload), ensure_ascii=False, indent=2)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.",
                                     delete=False) as handle:
        handle.write(text)
        temp = Path(handle.name)
    os.replace(temp, path)


class EventLog:
    """每行一筆事件，同時印到 stdout（systemd journal）；全部先經 Scrubber。"""

    def __init__(self, path: Path, scrubber: Scrubber, *, echo: bool = True) -> None:
        self._file = open(path, "a", encoding="utf-8")
        self._lock = threading.Lock()
        self._scrubber = scrubber
        self._echo = echo
        self.counts = {"INFO": 0, "WARN": 0, "ERROR": 0}
        self.first_errors: List[Dict[str, Any]] = []

    def emit(self, level: str, kind: str, **fields: Any) -> None:
        record = self._scrubber.payload({"at": _now().isoformat(timespec="milliseconds"), "level": level,
                                         "kind": kind, **fields})
        line = json.dumps(record, ensure_ascii=False, default=str)
        with self._lock:
            self.counts[level] += 1
            if level == "ERROR" and len(self.first_errors) < 20:
                self.first_errors.append(record)
            self._file.write(line + "\n")
            self._file.flush()
        if self._echo:
            print(line, flush=True)

    def close(self) -> None:
        with self._lock:
            self._file.close()


class DayStore:
    def __init__(self, root: Path, day: date, run_id: str) -> None:
        self.root = Path(root)
        self.day = day
        self.run_id = run_id
        self.dir = self.root / day.isoformat()
        self.dir.mkdir(parents=True, exist_ok=True, mode=0o700)

    def path(self, name: str) -> Path:
        return self.dir / name

    def run_files(self) -> Dict[str, int]:
        return {item.name: item.stat().st_size for item in sorted(self.dir.glob(f"*_{self.run_id}.*"))}


# =============================================================================
# 登入與 REST
# =============================================================================


class MarketSession:
    """持有行情 token、REST client 與 WebSocket 端點；token 失效時重新交換。

    SDK 的 init_realtime 只會產生一條 WebSocket（`.stock` 會被快取），所以這裡照它的作法自行交換
    token 並建立 client，第二條連線與每次重連都建立新的 client 物件。兩條連線共用同一個 token，
    只有在認證失敗時才重新交換（一個 token 能否同時支撐兩條連線，第 1 階段第一天實測確認）。
    """

    def __init__(self, sdk: Any, mode: Any, *, rest_factory: Optional[Callable[[str], Any]] = None,
                 ws_factory: Optional[Callable[[str, str], Any]] = None) -> None:
        self._sdk = sdk
        self._mode = mode
        self._rest_factory = rest_factory or _sdk_rest_factory
        self._ws_factory = ws_factory or functools.partial(_sdk_ws_factory, mode)
        self._lock = threading.Lock()
        self._token = ""
        self._ws_url = ""
        self.rest: Any = None
        self.refreshes = -1
        self.refresh()

    def refresh(self) -> None:
        with self._lock:
            self._token = self._sdk.exchange_realtime_token()
            self._ws_url = self._sdk.realtime_ws_url(getattr(self._mode, "value", self._mode))
            self.rest = self._rest_factory(self._token)
            self.refreshes += 1

    def new_ws_client(self) -> Any:
        with self._lock:
            token, url = self._token, self._ws_url
        return self._ws_factory(token, url)


def _sdk_rest_factory(token: str) -> Any:
    from fubon_neo.adapter import build_rest_client
    return build_rest_client(token).stock


def _sdk_ws_factory(mode: Any, token: str, url: str) -> Any:
    from fubon_neo.adapter import build_websocket_client
    return build_websocket_client(mode, token, None, url).stock


class RestClient:
    """REST 呼叫統一套上配額與逾時；429 退避後重試，401／403 重新交換 token 一次。"""

    def __init__(self, session: MarketSession, budget: RateBudget, events: EventLog, *, timeout: float = 20.0,
                 backoff_seconds: float = 60.0, max_rate_limited: int = 5,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self._session = session
        self._budget = budget
        self._events = events
        self._timeout = timeout
        self._backoff = backoff_seconds
        self._max_rate_limited = max_rate_limited
        self._sleep = sleep
        self.rate_limited = 0

    def call(self, bucket: str, path: str, **params: Any) -> Any:
        group, method = path.split(".")
        refreshed = False
        while True:
            function = getattr(getattr(self._session.rest, group), method)
            self._budget.acquire(bucket)
            try:
                return call_with_timeout(lambda: function(**params), self._timeout)
            except CallTimeout as exc:
                raise RestError("TIMEOUT", detail=str(exc)) from exc
            except Exception as exc:  # noqa: BLE001 - SDK 例外型別依版本不同
                status = _to_int(getattr(exc, "status_code", None))
                detail = str(getattr(exc, "response_text", "") or exc)[:300]
            if status == 429:
                self.rate_limited += 1
                if self.rate_limited > self._max_rate_limited:
                    raise RestError("RATE_LIMITED", status=status, detail=detail)
                self._events.emit("WARN", "rest_rate_limited", path=path, count=self.rate_limited,
                                  backoff_seconds=self._backoff)
                self._sleep(self._backoff)
                continue
            if status in (401, 403) and not refreshed:
                refreshed = True
                self._events.emit("WARN", "rest_auth_refresh", path=path, status=status)
                self._session.refresh()
                continue
            raise RestError("HTTP_ERROR", status=status, detail=detail)


def load_credentials() -> Dict[str, Optional[str]]:
    personal_id = os.getenv("FUBON_PERSONAL_ID") or ""
    cert_path = os.getenv("FUBON_CERT_PATH") or ""
    api_key = os.getenv("FUBON_API_KEY") or None
    password = os.getenv("FUBON_PASSWORD") or None
    if not personal_id or not cert_path or not (api_key or password):
        raise SystemExit("缺少環境變數 FUBON_PERSONAL_ID、FUBON_CERT_PATH，或 FUBON_API_KEY／FUBON_PASSWORD")
    return {"personal_id": personal_id, "cert_path": cert_path, "cert_password": os.getenv("FUBON_CERT_PASSWORD") or None,
            "api_key": api_key, "password": password}


def login(sdk: Any, credentials: Mapping[str, Optional[str]], scrubber: Scrubber) -> Dict[str, Any]:
    if credentials.get("api_key"):
        result = sdk.apikey_login(credentials["personal_id"], credentials["api_key"],
                                  credentials["cert_path"], credentials.get("cert_password"))
    else:
        result = sdk.login(credentials["personal_id"], credentials["password"],
                           credentials["cert_path"], credentials.get("cert_password"))
    if not getattr(result, "is_success", False):
        return {"ok": False, "message": scrubber.text(getattr(result, "message", ""))}
    return {"ok": True, "accounts": len(getattr(result, "data", None) or [])}


def _real_sdk() -> Tuple[Any, Any]:
    try:
        from fubon_neo.sdk import FubonSDK, Mode
    except ImportError as exc:
        raise SystemExit(f"無法載入 fubon_neo（{exc}）；請改用 .venv/bin/python 執行，SDK 不支援 Python 3.14") from exc
    return FubonSDK(), Mode.Speed


@dataclass
class Runtime:
    """外部依賴集中在這裡，離線自我測試以假物件替換。"""

    sdk_factory: Callable[[], Tuple[Any, Any]]
    credentials: Mapping[str, Optional[str]]
    rest_factory: Optional[Callable[[str], Any]] = None
    ws_factory: Optional[Callable[[str, str], Any]] = None
    now: Callable[[], datetime] = _now
    sleep: Callable[[float], None] = time.sleep
    install_signals: bool = True
    echo: bool = True


def fetch_snapshot(rest: RestClient, writer: GzJsonlWriter, phase: str,
                   events: EventLog) -> Tuple[List[Mapping[str, Any]], Dict[str, Any], Dict[str, Any]]:
    """TSE、OTC 各抓一次 ALLBUT0999；原始回應寫檔，回傳（列, 各市場日期, 錯誤）。"""
    rows: List[Mapping[str, Any]] = []
    dates: Dict[str, Any] = {}
    errors: Dict[str, Any] = {}
    lines: List[str] = []
    for market in ("TSE", "OTC"):
        try:
            payload = rest.call("snapshot", "snapshot.quotes", market=market, type="ALLBUT0999")
        except RestError as exc:
            errors[market] = {"reason": exc.reason, "status": exc.status, "detail": exc.detail}
            continue
        lines.append(json.dumps({"fetched_at": _now().isoformat(timespec="milliseconds"), "phase": phase,
                                 "market": market, "payload": payload}, ensure_ascii=False))
        dates[market] = payload.get("date") if isinstance(payload, Mapping) else None
        rows.extend(_data_rows(payload))
    writer.write_batch(lines)
    if errors:
        events.emit("WARN", "snapshot_error", phase=phase, errors=errors)
    return rows, dates, errors


# =============================================================================
# WebSocket 錄製
# =============================================================================


_STOP = object()


def connect_client(client: Any, timeout: float) -> None:
    """SDK 的 connect() 以無 sleep 的迴圈等待認證；socket 一直沒開時永遠不會結束。

    逾時後把認證狀態設成失敗，讓那個迴圈自行結束，避免每次重試都留下一條空轉的執行緒。
    必須等迴圈真的結束才能呼叫 disconnect()：SDK 的 disconnect() 會把狀態改回 PENDING，
    迴圈還沒看到失敗狀態就會繼續空轉。
    """
    box: Dict[str, Any] = {}

    def run() -> None:
        try:
            client.connect()
        except BaseException as exc:  # noqa: BLE001 - 原樣交回呼叫端判斷
            box["error"] = exc

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        inner = getattr(client, "_client", client)
        try:
            inner.error = TimeoutError(f"WebSocket {timeout:g} 秒內未完成認證")
            inner.auth_status = SDK_AUTH_FAILED
        except Exception:  # noqa: BLE001 - 只是盡力釋放空轉執行緒
            pass
        worker.join(5.0)
        raise ConnectTimeout(f"{timeout:g} 秒內未完成連線與認證", released=not worker.is_alive())
    if "error" in box:
        raise box["error"]


class WsConnection:
    """一條 WebSocket 連線：SDK 回呼只把原始訊息放進有上限的佇列，寫檔執行緒負責解析統計與壓縮寫入。

    重連一律建立新的 client 物件：SDK 被伺服器關閉後 auth_status 仍停在已認證，沿用舊物件
    呼叫 connect() 會直接返回，之後的訂閱送到已關閉的連線。
    缺口以 marker 寫在原始檔中資料遺失的位置，manifest 另記錄缺口前最後一筆與之後第一筆的來源時間。
    """

    def __init__(self, name: str, subscriptions: Sequence[Tuple[str, Sequence[str]]], session: MarketSession,
                 writer: GzJsonlWriter, events: EventLog, stop: threading.Event, *, day: date, trial_start_ns: int,
                 batch: int = 20, batch_pause: float = 0.5, connect_timeout: float = 20.0, ack_timeout: float = 30.0,
                 queue_size: int = 200_000, flush_seconds: float = 5.0, backoff_base: float = 1.0,
                 backoff_max: float = 60.0) -> None:
        self.subscriptions = [(channel, list(symbols)) for channel, symbols in subscriptions]
        total = sum(len(symbols) for _, symbols in self.subscriptions)
        if total > WS_SUBSCRIPTION_CAP:
            raise ValueError(f"{name} 訂閱 {total} 個，超過單一連線上限 {WS_SUBSCRIPTION_CAP}")
        self.name = name
        self._session = session
        self._writer = writer
        self._events = events
        self._stop = stop
        self._day_lo, self._day_hi = day_bounds_us(day)
        self._trial_start_ns = trial_start_ns
        self._batch = batch
        self._batch_pause = batch_pause
        self._connect_timeout = connect_timeout
        self._ack_timeout = ack_timeout
        self._flush_seconds = flush_seconds
        self._backoff_base = backoff_base
        self._backoff_max = backoff_max
        self.queue: "queue.Queue[Any]" = queue.Queue(maxsize=queue_size)
        # 統計由寫檔執行緒更新、其他執行緒讀取；SDK 執行緒只用 _drop_lock，不必等寫檔執行緒解析訊息。
        self._lock = threading.Lock()
        self._drop_lock = threading.Lock()
        # SDK 執行緒（on_message）維護
        self._drop: Optional[Dict[str, Any]] = None
        self.dropped = 0
        # 寫檔執行緒維護（讀取時持有 _lock）
        self._acked: Dict[str, set] = {}
        self._ack_rows: Dict[str, int] = {}
        self.channels: Dict[str, Dict[str, Any]] = {}
        self.event_counts: Dict[str, int] = {}
        self.gaps: List[Dict[str, Any]] = []
        self._open_gap: Optional[Dict[str, Any]] = None
        self._awaiting_after: List[Dict[str, Any]] = []
        self.last_source_time: Optional[int] = None
        self.date_mismatch = 0
        self.server_errors: List[Any] = []
        self.unparsable = 0
        self.handler_errors = 0
        self.writer_errors = 0
        self.queue_high = 0
        # 管理執行緒維護
        self.generation = 0
        self.clients_built = 0
        self.reconnects = 0
        self.connect_failures = 0
        self.missing: Dict[str, List[str]] = {}
        self.subscribed_once = False
        self._gap_kind: Optional[str] = "startup"
        self._disconnect_info: Optional[Dict[str, Any]] = None
        self._manager = threading.Thread(target=self._run, name=f"ws-{name}", daemon=True)
        self._writer_thread = threading.Thread(target=self._write_loop, name=f"writer-{name}", daemon=True)

    # ---- SDK 執行緒 ---------------------------------------------------------

    def on_message(self, raw: Any) -> None:
        recv = time.time_ns()
        with self._drop_lock:
            if self._drop is not None:
                end = dict(self._drop, end_recv=recv)
                try:
                    self.queue.put_nowait(("marker", recv, {"gap": end}))
                except queue.Full:
                    self._drop["dropped"] += 1
                    self.dropped += 1
                    return
                self._drop = None
            try:
                self.queue.put_nowait(("raw", recv, raw))
            except queue.Full:
                self.dropped += 1
                # 佇列已滿放不進開始標記；結束標記會同時帶開始時間與遺失筆數。
                self._drop = {"kind": "queue_full", "start_recv": recv, "dropped": 1}

    def _on_disconnect(self, closed: threading.Event, *items: Any) -> None:
        self._disconnect_info = {"recv": time.time_ns(), "detail": [str(item) for item in items]}
        closed.set()

    # ---- 管理執行緒 -----------------------------------------------------------

    def start(self) -> None:
        self._writer_thread.start()
        self._manager.start()

    def _put_marker(self, marker: Dict[str, Any]) -> None:
        try:
            self.queue.put(("marker", time.time_ns(), marker), timeout=30)
        except queue.Full:
            self._events.emit("ERROR", "ws_marker_lost", conn=self.name, marker=marker)

    def _run(self) -> None:
        backoff = self._backoff_base
        while not self._stop.is_set():
            client = None
            closed = threading.Event()
            self._disconnect_info = None
            safe_to_disconnect = True
            try:
                client = self._session.new_ws_client()
                self.clients_built += 1
                client.on("message", self.on_message)
                client.on("disconnect", functools.partial(self._on_disconnect, closed))
                # pyee 在 error 事件沒有 listener 時會直接丟出例外。
                client.on("error", lambda *items: self._events.emit(
                    "WARN", "ws_client_error", conn=self.name, detail=[str(item) for item in items]))
                self._put_marker({"generation": self.generation + 1})
                connect_client(client, self._connect_timeout)
                self.generation += 1
                self._subscribe_all(client)
                if self._stop.is_set():
                    break
                self._after_subscribed()
                backoff = self._backoff_base
                while not self._stop.is_set() and not closed.wait(0.5):
                    pass
            except Exception as exc:  # noqa: BLE001 - 任何連線錯誤都進入重連
                self.connect_failures += 1
                if isinstance(exc, ConnectTimeout) and not exc.released:
                    safe_to_disconnect = False
                    self._events.emit("ERROR", "ws_connect_thread_stuck", conn=self.name)
                message = f"{type(exc).__name__}: {exc}"
                self._events.emit("WARN", "ws_connect_failed", conn=self.name, error=message)
                if any(text in message for text in SDK_AUTH_ERRORS):
                    try:
                        self._session.refresh()
                        self._events.emit("WARN", "ws_token_refreshed", conn=self.name)
                    except Exception as refresh_exc:  # noqa: BLE001
                        self._events.emit("ERROR", "ws_token_refresh_failed", conn=self.name, error=str(refresh_exc))
            finally:
                if client is not None and safe_to_disconnect:
                    try:
                        call_with_timeout(client.disconnect, 10)
                    except Exception:  # noqa: BLE001 - 舊 client 已不再使用
                        pass
            if self._stop.is_set():
                break
            if self._gap_kind is None:
                info = self._disconnect_info or {"recv": time.time_ns(), "detail": ["連線錯誤"]}
                self._gap_kind = "disconnect"
                self._put_marker({"gap_open": {"kind": "disconnect", "start_recv": info["recv"],
                                               "detail": info["detail"]}})
                self._events.emit("WARN", "ws_disconnected", conn=self.name, detail=info["detail"])
            self.reconnects += 1
            self._stop.wait(backoff)
            backoff = min(backoff * 2, self._backoff_max)

    def _subscribe_all(self, client: Any) -> None:
        for channel, symbols in self.subscriptions:
            for start in range(0, len(symbols), self._batch):
                if self._stop.is_set():
                    return
                client.subscribe({"channel": channel, "symbols": symbols[start:start + self._batch]})
                self._stop.wait(self._batch_pause)
        deadline = time.monotonic() + self._ack_timeout
        while time.monotonic() < deadline and not self._stop.is_set():
            if not self._missing_acks():
                break
            time.sleep(0.1)
        self.missing = self._missing_acks()
        if self.missing:
            self._events.emit("ERROR", "ws_subscribe_incomplete", conn=self.name, generation=self.generation,
                              missing={channel: len(items) for channel, items in self.missing.items()},
                              sample={channel: items[:10] for channel, items in self.missing.items()})
        else:
            self._events.emit("INFO", "ws_subscribed", conn=self.name, generation=self.generation,
                              requested={channel: len(symbols) for channel, symbols in self.subscriptions})

    def _missing_acks(self) -> Dict[str, List[str]]:
        missing: Dict[str, List[str]] = {}
        with self._lock:
            for channel, symbols in self.subscriptions:
                if self._ack_rows.get(channel, 0) >= len(symbols):
                    continue
                acked = self._acked.get(channel, set())
                missing[channel] = [symbol for symbol in symbols if symbol not in acked]
        return missing

    def _after_subscribed(self) -> None:
        now_ns = time.time_ns()
        if self._gap_kind == "startup":
            # 試撮開始前就完成訂閱不算缺口。
            if now_ns > self._trial_start_ns:
                self._put_marker({"gap": {"kind": "startup", "start_recv": self._trial_start_ns, "end_recv": now_ns}})
        elif self._gap_kind is not None:
            self._put_marker({"gap_close": {"end_recv": now_ns}})
        self._gap_kind = None
        self.subscribed_once = True

    def close(self, timeout: float = 30.0) -> None:
        """呼叫前先設定 stop；等管理執行緒斷線後送出結束訊號，寫檔執行緒寫完最後一批才返回。"""
        self._manager.join(timeout)
        if self._gap_kind == "startup" and time.time_ns() > self._trial_start_ns:
            self._put_marker({"gap": {"kind": "startup", "start_recv": self._trial_start_ns, "end_recv": None}})
        try:
            self.queue.put(_STOP, timeout=timeout)
        except queue.Full:
            self._events.emit("ERROR", "ws_writer_stop_failed", conn=self.name)
        self._writer_thread.join(timeout * 2)

    # ---- 寫檔執行緒 -----------------------------------------------------------

    def _write_loop(self) -> None:
        batch: List[str] = []
        last_flush = time.monotonic()
        while True:
            try:
                item = self.queue.get(timeout=0.5)
            except queue.Empty:
                item = None
            if item is _STOP:
                break
            if item is not None:
                self.queue_high = max(self.queue_high, self.queue.qsize() + 1)
                batch.append(self._handle(item))
            if batch and (len(batch) >= FLUSH_LINES or time.monotonic() - last_flush >= self._flush_seconds):
                self._flush(batch)
                batch = []
                last_flush = time.monotonic()
        with self._lock:
            if self._open_gap is not None:
                self._open_gap["open_at_end"] = True
                self._open_gap = None
        self._flush(batch)
        try:
            self._writer.close()
        except OSError as exc:
            self._events.emit("ERROR", "ws_write_failed", conn=self.name, error=str(exc))

    def _flush(self, batch: List[str]) -> None:
        try:
            self._writer.write_batch(batch)
        except OSError as exc:
            self.writer_errors += 1
            if self.writer_errors == 1:
                self._events.emit("ERROR", "ws_write_failed", conn=self.name, error=str(exc))

    def _handle(self, item: Tuple[str, int, Any]) -> str:
        kind, recv, payload = item
        try:
            with self._lock:
                if kind == "marker":
                    self._handle_marker(payload)
                    return json.dumps({"recv": recv, "marker": payload}, ensure_ascii=False)
                raw = payload.decode("utf-8") if isinstance(payload, bytes) else str(payload)
                self._handle_raw(raw)
                return json.dumps({"recv": recv, "raw": raw}, ensure_ascii=False)
        except Exception as exc:  # noqa: BLE001 - 統計失敗不能讓原始資料遺失
            self.handler_errors += 1
            if self.handler_errors == 1:
                self._events.emit("ERROR", "ws_handler_error", conn=self.name, error=f"{type(exc).__name__}: {exc}")
            return json.dumps({"recv": recv, "raw" if kind == "raw" else "marker": str(payload)}, ensure_ascii=False)

    def _handle_marker(self, marker: Mapping[str, Any]) -> None:
        if "generation" in marker:
            self._acked = {}
            self._ack_rows = {}
        elif "gap" in marker:
            record = {**marker["gap"], "last_time_before": self.last_source_time, "first_time_after": None}
            self.gaps.append(record)
            self._awaiting_after.append(record)
            self._events.emit("WARN", "ws_gap", conn=self.name, gap=record)
        elif "gap_open" in marker:
            record = {**marker["gap_open"], "end_recv": None, "last_time_before": self.last_source_time,
                      "first_time_after": None}
            self.gaps.append(record)
            self._open_gap = record
        elif "gap_close" in marker and self._open_gap is not None:
            self._open_gap["end_recv"] = marker["gap_close"]["end_recv"]
            self._awaiting_after.append(self._open_gap)
            self._events.emit("WARN", "ws_gap", conn=self.name, gap=self._open_gap)
            self._open_gap = None

    def _handle_raw(self, raw: str) -> None:
        try:
            message = json.loads(raw)
        except ValueError:
            self.unparsable += 1
            return
        if not isinstance(message, Mapping):
            self.unparsable += 1
            return
        event = str(message.get("event") or "")
        self.event_counts[event] = self.event_counts.get(event, 0) + 1
        if event == "data":
            channel = str(message.get("channel") or "unknown")
            body = message.get("data") if isinstance(message.get("data"), Mapping) else {}
            stats = self.channels.setdefault(channel, {"messages": 0, "bytes": 0, "trial": 0, "symbols": set(),
                                                       "first_time": None, "last_time": None})
            stats["messages"] += 1
            stats["bytes"] += len(raw)
            stats["trial"] += 1 if body.get("isTrial") else 0
            stats["symbols"].add(str(body.get("symbol") or ""))
            stamp = _to_int(body.get("time"))
            if stamp is None:
                return
            if not self._day_lo <= stamp < self._day_hi:
                self.date_mismatch += 1
                if self.date_mismatch == 1:
                    self._events.emit("ERROR", "ws_date_mismatch", conn=self.name, channel=channel,
                                      symbol=body.get("symbol"), time=stamp)
            if stats["first_time"] is None:
                stats["first_time"] = stamp
            stats["last_time"] = stamp
            self.last_source_time = stamp
            for record in self._awaiting_after:
                record["first_time_after"] = stamp
            self._awaiting_after = []
        elif event == "subscribed":
            rows = message.get("data")
            for row in rows if isinstance(rows, list) else [rows]:
                if not isinstance(row, Mapping):
                    continue
                channel = str(row.get("channel") or "other")
                self._ack_rows[channel] = self._ack_rows.get(channel, 0) + 1
                self._acked.setdefault(channel, set()).add(str(row.get("symbol") or ""))
        elif event == "error":
            if len(self.server_errors) < 20:
                self.server_errors.append(message.get("data"))
            self._events.emit("ERROR", "ws_server_error", conn=self.name, payload=message.get("data"))

    # ---- 查詢 -----------------------------------------------------------------

    def acked_symbols(self, channel: str) -> set:
        with self._lock:
            return set(self._acked.get(channel, set()))

    def summary(self) -> Dict[str, Any]:
        with self._lock:
            channels = {name: {**{key: value for key, value in stats.items() if key != "symbols"},
                               "symbols_with_data": len(stats["symbols"])} for name, stats in self.channels.items()}
            return {
                "name": self.name,
                "requested": {channel: len(symbols) for channel, symbols in self.subscriptions},
                "acked": dict(self._ack_rows),
                "missing": {channel: items[:50] for channel, items in self.missing.items()},
                "generation": self.generation, "clients_built": self.clients_built,
                "reconnects": self.reconnects, "connect_failures": self.connect_failures,
                "events": dict(self.event_counts), "channels": channels,
                "gaps": [dict(gap) for gap in self.gaps],
                "queue_size": self.queue.maxsize, "queue_high": self.queue_high, "dropped": self.dropped,
                "date_mismatch": self.date_mismatch, "server_errors": list(self.server_errors),
                "unparsable": self.unparsable, "handler_errors": self.handler_errors,
                "writer_errors": self.writer_errors, "file": self._writer.stats(),
            }


# =============================================================================
# 盤中錄製
# =============================================================================


@dataclass
class IntradaySchedule:
    trial_start: datetime
    snapshot_start: datetime
    trading_check_at: datetime
    end_at: datetime
    snapshot_interval: float = 30.0

    @classmethod
    def for_day(cls, day: date) -> "IntradaySchedule":
        return cls(trial_start=at_time(day, 8, 30), snapshot_start=at_time(day, 9, 0),
                   trading_check_at=at_time(day, 9, 5), end_at=at_time(day, 13, 35))


def latest_ranking(root: Path, day: date) -> Optional[Dict[str, Any]]:
    for folder in sorted((item for item in Path(root).iterdir() if item.is_dir() and item.name < day.isoformat()),
                         reverse=True):
        path = folder / "ranking.json"
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    return None


def choose_universe(rest: RestClient, writer: GzJsonlWriter, store: DayStore, size: int,
                    events: EventLog) -> Dict[str, Any]:
    """books 訂閱清單：同日較早的 run（重啟）＞開盤前快照（仍是前一交易日）＞前一天的 ranking.json。"""
    earlier = sorted(store.dir.glob("universe_*.json"))
    if earlier:
        data = json.loads(earlier[-1].read_text(encoding="utf-8"))
        return {**data, "source": f"same_day:{earlier[-1].name}"}
    rows, dates, errors = fetch_snapshot(rest, writer, "universe", events)
    today = store.day.isoformat()
    if len(dates) == 2 and all(isinstance(value, str) and value < today for value in dates.values()):
        return {"symbols": build_universe(rows, size), "source": "snapshot", "source_date": max(dates.values())}
    events.emit("WARN", "universe_snapshot_unusable", dates=dates, errors=errors)
    fallback = latest_ranking(store.root, store.day)
    if fallback:
        return {"symbols": list(fallback.get("symbols") or [])[:size], "source": "ranking_file",
                "source_date": fallback.get("date")}
    if rows:
        events.emit("ERROR", "universe_unverified", dates=dates)
        return {"symbols": build_universe(rows, size), "source": "snapshot_unverified", "source_date": dates}
    events.emit("ERROR", "universe_unavailable", errors=errors)
    return {"symbols": [], "source": "none", "source_date": None}


def run_intraday(args: argparse.Namespace, runtime: Runtime, schedule: Optional[IntradaySchedule] = None) -> int:
    started = runtime.now()
    day = started.date()
    schedule = schedule or IntradaySchedule.for_day(day)
    if started >= schedule.end_at:
        print(f"已過 {schedule.end_at:%H:%M}，不啟動盤中錄製", flush=True)
        return EXIT_OK
    run_id = f"{started:%H%M%S}"
    scrubber = Scrubber(runtime.credentials.values())
    store = DayStore(Path(args.root), day, run_id)
    events = EventLog(store.path(f"events_intraday_{run_id}.jsonl"), scrubber, echo=runtime.echo)
    manifest_path = store.path(f"manifest_intraday_{run_id}.json")
    stop = threading.Event()
    if runtime.install_signals:
        # systemd 停止服務送 SIGTERM；預設處理會跳過 finally，資料與 manifest 來不及寫完。
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        signal.signal(signal.SIGINT, lambda *_: stop.set())
    manifest: Dict[str, Any] = {"tool": Path(__file__).name, "kind": "intraday", "run": run_id, "day": day.isoformat(),
                                "started_at": started.isoformat(timespec="seconds"), "status": "RUNNING",
                                "read_only": True}
    snapshot_state: Dict[str, Any] = {"rounds": 0, "errors": 0, "round_errors": 0, "dates": {}, "stale_rounds": 0,
                                      "coverage_last": None, "coverage_min": None, "coverage_sum": 0.0,
                                      "coverage_rounds": 0}
    manifest["snapshots"] = snapshot_state
    connections: List[WsConnection] = []
    snapshot_writer: Optional[GzJsonlWriter] = None
    sdk = None
    exit_code = EXIT_ISSUES
    budget = RateBudget(BUDGET_PER_MINUTE, sleep=runtime.sleep)
    try:
        sdk, mode = runtime.sdk_factory()
        manifest["login"] = login(sdk, runtime.credentials, scrubber)
        if not manifest["login"]["ok"]:
            manifest["status"] = "LOGIN_FAILED"
            events.emit("ERROR", "login_failed", message=manifest["login"].get("message"))
            exit_code = EXIT_FATAL
            return exit_code
        session = MarketSession(sdk, mode, rest_factory=runtime.rest_factory, ws_factory=runtime.ws_factory)
        rest = RestClient(session, budget, events, sleep=runtime.sleep)
        snapshot_writer = GzJsonlWriter(store.path(f"snapshots_{run_id}.jsonl.gz"))
        universe = choose_universe(rest, snapshot_writer, store, args.universe_size, events)
        write_json_atomic(store.path(f"universe_{run_id}.json"), {**universe, "day": day.isoformat()}, scrubber)
        manifest["universe"] = {key: universe.get(key) for key in ("source", "source_date")}
        manifest["universe"].update({"size": len(universe["symbols"]), "head": universe["symbols"][:10]})
        events.emit("INFO", "universe", **manifest["universe"])
        trial_start_ns = to_ns(schedule.trial_start)
        for index, plan in enumerate(plan_connections(universe["symbols"], args.indices), start=1):
            writer = GzJsonlWriter(store.path(f"ws_conn{index}_{run_id}.jsonl.gz"))
            connection = WsConnection(f"conn{index}", plan, session, writer, events, stop, day=day,
                                      trial_start_ns=trial_start_ns, connect_timeout=args.connect_timeout,
                                      ack_timeout=args.ack_timeout, queue_size=args.queue_size,
                                      backoff_base=args.backoff_base)
            connections.append(connection)
            connection.start()
        status, last_today_rows = _snapshot_loop(rest, snapshot_writer, connections, schedule, day, stop, events,
                                                 snapshot_state, runtime, universe["symbols"],
                                                 lambda: _write_intraday_manifest(manifest_path, manifest,
                                                                                  connections, events, store,
                                                                                  budget, scrubber))
        manifest["status"] = status
        if last_today_rows:
            write_json_atomic(store.path("ranking.json"),
                              {"date": day.isoformat(), "symbols": build_universe(last_today_rows, 1000)}, scrubber)
    except Exception as exc:  # noqa: BLE001 - 任何未預期錯誤都要寫進 manifest
        manifest["status"] = "FATAL"
        manifest["fatal"] = scrubber.text(f"{type(exc).__name__}: {exc}")
        events.emit("ERROR", "fatal", error=manifest["fatal"])
        # 結束代碼 2 讓 systemd 重啟：重啟後沿用同日的 universe 檔、寫新的一組檔案，books 可以接著錄。
        exit_code = EXIT_FATAL
    finally:
        stop.set()
        for connection in connections:
            connection.close()
        if snapshot_writer is not None:
            snapshot_writer.close()
        if sdk is not None:
            try:
                sdk.logout()
            except Exception:  # noqa: BLE001 - 登出失敗不影響已錄的資料
                pass
            sdk.shutdown()
        manifest["finished_at"] = runtime.now().isoformat(timespec="seconds")
        if manifest["status"] == "NON_TRADING_DAY":
            exit_code = EXIT_OK
        elif manifest["status"] == "COMPLETE":
            exit_code = EXIT_OK if not _intraday_issues(connections, snapshot_state, events) else EXIT_ISSUES
        manifest["issues"] = _intraday_issues(connections, snapshot_state, events)
        manifest["exit_code"] = exit_code
        _write_intraday_manifest(manifest_path, manifest, connections, events, store, budget, scrubber)
        events.close()
    return exit_code


def _intraday_issues(connections: Sequence[WsConnection], snapshot_state: Mapping[str, Any],
                     events: EventLog) -> List[str]:
    issues = []
    for connection in connections:
        if connection.gaps:
            issues.append(f"{connection.name} 缺口 {len(connection.gaps)} 段")
        if connection.missing:
            issues.append(f"{connection.name} 訂閱不完整")
        if connection.dropped:
            issues.append(f"{connection.name} 佇列滿遺失 {connection.dropped} 筆")
        if connection.date_mismatch:
            issues.append(f"{connection.name} 日期不符 {connection.date_mismatch} 筆")
        if connection.writer_errors or connection.handler_errors:
            issues.append(f"{connection.name} 寫檔或解析錯誤")
    if snapshot_state.get("errors") or snapshot_state.get("round_errors"):
        issues.append(f"快照錯誤 {snapshot_state['errors']} 次、單輪失敗 {snapshot_state.get('round_errors', 0)} 次")
    if events.counts["ERROR"]:
        issues.append(f"ERROR 事件 {events.counts['ERROR']} 筆")
    return issues


def _write_intraday_manifest(path: Path, manifest: Dict[str, Any], connections: Sequence[WsConnection],
                             events: EventLog, store: DayStore, budget: RateBudget, scrubber: Scrubber) -> None:
    manifest["connections"] = [connection.summary() for connection in connections]
    manifest["events"] = dict(events.counts)
    manifest["first_errors"] = list(events.first_errors)
    manifest["rest_calls"] = dict(budget.counts)
    manifest["files"] = store.run_files()
    manifest["updated_at"] = _now().isoformat(timespec="seconds")
    write_json_atomic(path, manifest, scrubber)


def _snapshot_loop(rest: RestClient, writer: GzJsonlWriter, connections: Sequence[WsConnection],
                   schedule: IntradaySchedule, day: date, stop: threading.Event, events: EventLog,
                   state: Dict[str, Any], runtime: Runtime, universe: Sequence[str],
                   checkpoint: Callable[[], None]) -> Tuple[str, List[Mapping[str, Any]]]:
    """09:00 起每 30 秒一輪；09:05 判斷是否為交易日；每 10 輪更新一次 manifest。"""
    today = day.isoformat()
    next_at = schedule.snapshot_start
    trading_checked = False
    last_today_rows: List[Mapping[str, Any]] = []
    while not stop.is_set():
        current = runtime.now()
        if current >= schedule.end_at:
            return "COMPLETE", last_today_rows
        if current < next_at:
            stop.wait(max(0.0, min((next_at - current).total_seconds(), (schedule.end_at - current).total_seconds())))
            continue
        # 快照補得回來（收盤後另有 close 快照與逐筆），單輪的意外錯誤不能結束整個盤中錄製、拖垮 books。
        try:
            rows, dates, errors = fetch_snapshot(rest, writer, "intraday", events)
            state["rounds"] += 1
            state["errors"] += len(errors)
            for value in dates.values():
                state["dates"][str(value)] = state["dates"].get(str(value), 0) + 1
            # 只有兩個市場都回當天日期，這一輪才拿來算覆蓋率與隔天的排名。
            today_rows = rows if len(dates) == 2 and all(value == today for value in dates.values()) else []
            if dates and not today_rows:
                state["stale_rounds"] += 1
            if today_rows:
                last_today_rows = today_rows
                top = build_universe(today_rows, len(universe) or 500)
                covered = set().union(*(connection.acked_symbols("books") for connection in connections)) \
                    if connections else set()
                coverage = round(sum(1 for symbol in top if symbol in covered) / len(top), 4) if top else None
                if coverage is not None:
                    state["coverage_last"] = coverage
                    state["coverage_min"] = coverage if state["coverage_min"] is None else min(state["coverage_min"], coverage)
                    state["coverage_sum"] += coverage
                    state["coverage_rounds"] += 1
            if not trading_checked and current >= schedule.trading_check_at:
                trading_checked = True
                if not _is_trading_day(rest, dates, today, universe, events):
                    events.emit("WARN", "non_trading_day", snapshot_dates=dates)
                    return "NON_TRADING_DAY", []
            if state["rounds"] % 10 == 0:
                checkpoint()
        except Exception as exc:  # noqa: BLE001 - 記錄後繼續下一輪
            state["round_errors"] += 1
            events.emit("ERROR", "snapshot_round_failed", error=f"{type(exc).__name__}: {exc}")
        while next_at <= runtime.now():
            next_at += timedelta(seconds=schedule.snapshot_interval)
    return "STOPPED", last_today_rows


def _is_trading_day(rest: RestClient, dates: Mapping[str, Any], today: str, universe: Sequence[str],
                    events: EventLog) -> bool:
    """快照與 quote 的日期都不是今天才判定非交易日；只有一邊是今天時照常錄製並留下警告。"""
    snapshot_today = any(value == today for value in dates.values())
    symbol = universe[0] if universe else "2330"
    try:
        quote = rest.call("intraday", "intraday.quote", symbol=symbol)
        quote_date = quote.get("date") if isinstance(quote, Mapping) else None
    except RestError as exc:
        quote_date = None
        events.emit("WARN", "trading_check_quote_error", reason=exc.reason, status=exc.status)
    quote_today = quote_date == today
    events.emit("INFO" if snapshot_today and quote_today else "WARN", "trading_day_check",
                snapshot_dates=dict(dates), quote_symbol=symbol, quote_date=quote_date)
    return snapshot_today or quote_today


# =============================================================================
# 收盤後補抓
# =============================================================================


def default_backfill_date(moment: datetime) -> date:
    """14:35 以後補當天；凌晨啟動的重試補前一天。"""
    local = moment.astimezone(TAIPEI_TZ)
    if local.hour * 3600 + local.minute * 60 >= BACKFILL_EARLIEST_SECONDS:
        return local.date()
    return local.date() - timedelta(days=1)


def _load_state(path: Path, target: str) -> Dict[str, Any]:
    if path.exists():
        state = json.loads(path.read_text(encoding="utf-8"))
        if state.get("date") == target:
            return state
    return {"date": target, "tickers": {}, "symbols": {}}


def _intraday_status(store: DayStore) -> List[str]:
    statuses = []
    for path in sorted(store.dir.glob("manifest_intraday_*.json")):
        try:
            statuses.append(str(json.loads(path.read_text(encoding="utf-8")).get("status")))
        except ValueError:
            statuses.append("UNREADABLE")
    return statuses


def run_backfill(args: argparse.Namespace, runtime: Runtime) -> int:
    started = runtime.now()
    target_day = date.fromisoformat(args.date) if args.date else default_backfill_date(started)
    target = target_day.isoformat()
    deadline = at_time(target_day + timedelta(days=1), *BACKFILL_DEADLINE)
    run_id = f"{started:%H%M%S}"
    scrubber = Scrubber(runtime.credentials.values())
    store = DayStore(Path(args.root), target_day, run_id)
    events = EventLog(store.path(f"events_backfill_{run_id}.jsonl"), scrubber, echo=runtime.echo)
    manifest_path = store.path(f"manifest_backfill_{run_id}.json")
    state_path = store.path("backfill_state.json")
    manifest: Dict[str, Any] = {"tool": Path(__file__).name, "kind": "backfill", "run": run_id, "date": target,
                                "started_at": started.isoformat(timespec="seconds"), "status": "RUNNING",
                                "deadline": deadline.isoformat(timespec="seconds"), "read_only": True}
    stop = threading.Event()
    if runtime.install_signals:
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
        signal.signal(signal.SIGINT, lambda *_: stop.set())
    lock_file = open(store.path(".backfill.lock"), "w")
    budget = RateBudget(BUDGET_PER_MINUTE, sleep=runtime.sleep)
    writers: Dict[str, GzJsonlWriter] = {}
    state = _load_state(state_path, target)
    sdk = None
    try:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            manifest["status"] = "LOCKED"
            events.emit("WARN", "backfill_locked", detail="同一天的補抓仍在執行")
            return EXIT_OK
        if started >= deadline:
            manifest["status"] = "DEADLINE"
            events.emit("ERROR", "backfill_deadline_passed", deadline=manifest["deadline"])
            return EXIT_ISSUES
        statuses = _intraday_status(store)
        if "NON_TRADING_DAY" in statuses:
            manifest["status"] = "NON_TRADING_DAY"
            events.emit("INFO", "non_trading_day", source="intraday manifest")
            return EXIT_OK
        sdk, mode = runtime.sdk_factory()
        manifest["login"] = login(sdk, runtime.credentials, scrubber)
        if not manifest["login"]["ok"]:
            manifest["status"] = "LOGIN_FAILED"
            events.emit("ERROR", "login_failed", message=manifest["login"].get("message"))
            return EXIT_FATAL
        session = MarketSession(sdk, mode, rest_factory=runtime.rest_factory, ws_factory=runtime.ws_factory)
        rest = RestClient(session, budget, events, sleep=runtime.sleep)
        for name in ("snapshots_close", "tickers", "quotes_close", "rest_trades"):
            writers[name] = GzJsonlWriter(store.path(f"{name}_{run_id}.jsonl.gz"))
        rows, dates, errors = fetch_snapshot(rest, writers["snapshots_close"], "close", events)
        manifest["snapshot"] = {"dates": dates, "errors": errors, "rows": len(rows)}
        if len(dates) != 2:
            # 少一個市場時股票清單只剩一半，不能拿來判斷補抓是否完成。
            manifest["status"] = "SNAPSHOT_FAILED"
            events.emit("ERROR", "backfill_snapshot_failed", errors=errors)
            return EXIT_ISSUES
        if any(isinstance(value, str) and value > target for value in dates.values()):
            manifest["status"] = "ROLLED_OVER"
            events.emit("ERROR", "backfill_rolled_over", snapshot_dates=dates)
            return EXIT_ISSUES
        if not all(value == target for value in dates.values()):
            # 快照還停在前一個交易日：target 不是交易日，或盤中錄製已判定交易日卻抓不到當天資料。
            traded = any(status in ("COMPLETE", "STOPPED", "RUNNING", "FATAL") for status in statuses)
            manifest["status"] = "SNAPSHOT_STALE" if traded else "NON_TRADING_DAY"
            events.emit("ERROR" if traded else "INFO", "backfill_snapshot_not_target", snapshot_dates=dates,
                        intraday_statuses=statuses)
            return EXIT_ISSUES if traded else EXIT_OK
        symbols = build_universe(rows, len(rows))
        manifest["snapshot"]["symbols"] = len(symbols)
        manifest["status"] = _backfill_symbols(rest, symbols, target, deadline, state, state_path, writers,
                                               events, stop, runtime, scrubber, args, run_id)
    except Exception as exc:  # noqa: BLE001 - 任何未預期錯誤都要寫進 manifest
        manifest["status"] = "FATAL"
        manifest["fatal"] = scrubber.text(f"{type(exc).__name__}: {exc}")
        events.emit("ERROR", "fatal", error=manifest["fatal"])
    finally:
        for writer in writers.values():
            writer.close()
        if sdk is not None:
            try:
                sdk.logout()
            except Exception:  # noqa: BLE001 - 登出失敗不影響已抓的資料
                pass
            sdk.shutdown()
        # LOCKED 時狀態檔屬於另一個仍在執行的補抓，不能覆寫。
        if manifest["status"] != "LOCKED" and (state.get("symbols") or state.get("tickers")):
            write_json_atomic(state_path, state, scrubber)
        manifest.update(_backfill_summary(state))
        manifest["exit_code"] = {"COMPLETE": EXIT_OK, "NON_TRADING_DAY": EXIT_OK, "LOCKED": EXIT_OK,
                                 "LOGIN_FAILED": EXIT_FATAL}.get(manifest["status"], EXIT_ISSUES)
        if manifest["status"] == "FATAL" and sdk is None:
            manifest["exit_code"] = EXIT_FATAL
        manifest["finished_at"] = runtime.now().isoformat(timespec="seconds")
        manifest["rest_calls"] = dict(budget.counts)
        manifest["events"] = dict(events.counts)
        manifest["first_errors"] = list(events.first_errors)
        manifest["files"] = {name: writer.stats() for name, writer in writers.items()}
        write_json_atomic(manifest_path, manifest, scrubber)
        events.close()
        lock_file.close()
    return manifest["exit_code"]


def _backfill_summary(state: Mapping[str, Any]) -> Dict[str, Any]:
    def count(entries: Mapping[str, Any]) -> Dict[str, int]:
        result: Dict[str, int] = {}
        for entry in entries.values():
            result[entry["status"]] = result.get(entry["status"], 0) + 1
        return result

    symbols = state.get("symbols") or {}
    problems = [{"symbol": symbol, **entry} for symbol, entry in symbols.items() if entry["status"] != "verified"]
    return {"tickers": count(state.get("tickers") or {}), "trades": count(symbols), "trade_problems": problems[:100]}


def _backfill_symbols(rest: RestClient, symbols: Sequence[str], target: str, deadline: datetime,
                      state: Dict[str, Any], state_path: Path, writers: Mapping[str, GzJsonlWriter],
                      events: EventLog, stop: threading.Event, runtime: Runtime, scrubber: Scrubber,
                      args: argparse.Namespace, run_id: str) -> str:
    """ticker 先抓（換日時間未量過，可能早於逐筆）；逐筆每檔核對 quote.total，完成的股票下次跳過。"""
    tickers, trades = state["tickers"], state["symbols"]
    consecutive_errors = 0

    def checkpoint(done: int) -> None:
        if done % 50 == 0:
            write_json_atomic(state_path, state, scrubber)

    try:
        lines: List[str] = []
        for done, symbol in enumerate(symbols, start=1):
            if stop.is_set() or runtime.now() >= deadline:
                break
            if (tickers.get(symbol) or {}).get("status") == "ok":
                continue
            try:
                payload = rest.call("intraday", "intraday.ticker", symbol=symbol)
                consecutive_errors = 0
            except RestError as exc:
                if exc.reason == "RATE_LIMITED":
                    raise
                consecutive_errors += 1
                tickers[symbol] = {"status": "error", "run": run_id, "reason": exc.reason, "http_status": exc.status}
                if consecutive_errors >= args.max_consecutive_errors:
                    raise
                continue
            lines.append(json.dumps({"fetched_at": _now().isoformat(timespec="milliseconds"), "symbol": symbol,
                                     "payload": payload}, ensure_ascii=False))
            found = payload.get("date") if isinstance(payload, Mapping) else None
            tickers[symbol] = {"status": "ok" if found == target else "date_mismatch", "run": run_id, "date": found}
            if len(lines) >= 100:
                writers["tickers"].write_batch(lines)
                lines = []
            checkpoint(done)
        writers["tickers"].write_batch(lines)
        mismatched_tickers = sum(1 for entry in tickers.values() if entry["status"] == "date_mismatch")
        if mismatched_tickers:
            events.emit("WARN", "ticker_date_mismatch", count=mismatched_tickers)
        events.emit("INFO", "tickers_done", **{key: sum(1 for entry in tickers.values() if entry["status"] == key)
                                              for key in ("ok", "date_mismatch", "error")})

        for done, symbol in enumerate(symbols, start=1):
            if stop.is_set():
                return "STOPPED"
            if runtime.now() >= deadline:
                events.emit("ERROR", "backfill_deadline_reached")
                return "DEADLINE"
            entry = trades.get(symbol) or {}
            if entry.get("status") == "verified":
                continue
            attempts = int(entry.get("attempts") or 0) + 1
            try:
                trades[symbol] = {**_backfill_one(rest, symbol, target, writers, args.page_cap), "run": run_id,
                                  "attempts": attempts}
                consecutive_errors = 0
            except DateMismatch as exc:
                if exc.rolled_over:
                    events.emit("ERROR", "backfill_rolled_over", symbol=symbol, found=exc.found)
                    return "ROLLED_OVER"
                trades[symbol] = {"status": "date_mismatch", "run": run_id, "attempts": attempts, "found": exc.found}
            except RestError as exc:
                if exc.reason == "RATE_LIMITED":
                    raise
                consecutive_errors += 1
                trades[symbol] = {"status": "error", "run": run_id, "attempts": attempts, "reason": exc.reason,
                                  "http_status": exc.status}
                if consecutive_errors >= args.max_consecutive_errors:
                    raise
            if trades[symbol]["status"] != "verified":
                events.emit("WARN", "trades_not_verified", symbol=symbol, entry=trades[symbol])
            checkpoint(done)
    except RestError as exc:
        events.emit("ERROR", "backfill_stopped", reason=exc.reason, status=exc.status, detail=exc.detail)
        return "RATE_LIMITED" if exc.reason == "RATE_LIMITED" else "REST_FAILED"
    finally:
        write_json_atomic(state_path, state, scrubber)
    complete = all((trades.get(symbol) or {}).get("status") == "verified" for symbol in symbols) and all(
        (tickers.get(symbol) or {}).get("status") == "ok" for symbol in symbols)
    return "COMPLETE" if complete else "INCOMPLETE"


def _backfill_one(rest: RestClient, symbol: str, target: str, writers: Mapping[str, GzJsonlWriter],
                  page_cap: int) -> Dict[str, Any]:
    """先取 quote 再翻頁；兩者都在收盤後，quote.total 可以當作完整性的基準。每檔寫成一個 gzip member。"""
    quote_lines: List[str] = []
    trade_lines: List[str] = []
    try:
        quote = rest.call("intraday", "intraday.quote", symbol=symbol)
        quote_lines.append(json.dumps({"fetched_at": _now().isoformat(timespec="milliseconds"), "symbol": symbol,
                                       "payload": quote}, ensure_ascii=False))
        found = quote.get("date") if isinstance(quote, Mapping) else None
        if found != target:
            raise DateMismatch(found, target)
        total = quote.get("total") if isinstance(quote.get("total"), Mapping) else {}
        if _to_int(total.get("transaction")) == 0:
            return {"status": "verified", "pages": 0, "rows": 0, "transaction": 0}

        def fetch(offset: int, limit: int) -> List[Mapping[str, Any]]:
            payload = rest.call("intraday", "intraday.trades", symbol=symbol, offset=offset, limit=limit, sort="asc")
            trade_lines.append(json.dumps({"fetched_at": _now().isoformat(timespec="milliseconds"), "symbol": symbol,
                                           "offset": offset, "limit": limit, "payload": payload}, ensure_ascii=False))
            rows = _data_rows(payload)
            page_date = payload.get("date") if isinstance(payload, Mapping) else None
            if page_date != target and (rows or page_date is not None):
                raise DateMismatch(page_date, target)
            return rows

        paged = page_trades(fetch, PAGE_SIZE, page_cap)
        check = trade_check(paged["rows"], total)
        status = "verified" if check["ok"] and paged["stop_reason"] in ("SHORT_PAGE", "EMPTY_PAGE") else "mismatch"
        return {"status": status, "pages": paged["pages"], "duplicates": paged["duplicates"],
                "stop_reason": paged["stop_reason"], "rows": check["rows"],
                "regular_rows": check["regular_rows"], "transaction": check["quote_total_transaction"],
                "size_sum_regular": check["size_sum_regular"], "trade_volume": check["quote_total_trade_volume"]}
    finally:
        writers["quotes_close"].write_batch(quote_lines)
        writers["rest_trades"].write_batch(trade_lines)


# =============================================================================
# 離線自我測試（假的 SDK 模擬實測過的行為與 SDK 原始碼中的陷阱）
# =============================================================================


class _FakeLogin:
    is_success = True
    data = [object()]
    message = ""


class _FakeSdk:
    def __init__(self) -> None:
        self.tokens = 0
        self.logged_out = False

    def apikey_login(self, *args: Any) -> Any:
        return _FakeLogin()

    def exchange_realtime_token(self) -> str:
        self.tokens += 1
        return f"token-{self.tokens}"

    def realtime_ws_url(self, mode: str) -> str:
        return "wss://fake/marketdata"

    def logout(self) -> None:
        self.logged_out = True

    def shutdown(self) -> None:
        pass


class _FakeWsServer:
    """依訂閱回 ack，每檔推一筆 data；超過 300 個訂閱回 error，與 11/26 實測一致。"""

    def __init__(self, stamp: Callable[[], int]) -> None:
        self.stamp = stamp
        self.clients: List["_FakeWsInner"] = []
        self.lock = threading.Lock()

    def subscribe(self, client: "_FakeWsInner", channel: str, symbols: Sequence[str]) -> None:
        acks = []
        for symbol in symbols:
            if len(client.subscribed) >= WS_SUBSCRIPTION_CAP:
                client.emit("message", json.dumps({"event": "error", "data": {"code": 1001,
                                                                               "message": "Subscription limit exceeded"}}))
                break
            client.subscribed.append((channel, symbol))
            acks.append({"id": f"{channel}-{symbol}", "channel": channel, "symbol": symbol})
        client.emit("message", json.dumps({"event": "subscribed", "data": acks}))
        for channel_name, symbol in client.subscribed[-len(acks):] if acks else []:
            client.emit("message", json.dumps({"event": "data", "channel": channel_name,
                                               "data": {"symbol": symbol, "time": self.stamp(), "bids": [], "asks": []}}))

    def push(self, stamp: int) -> None:
        for client in list(self.clients):
            if client.open:
                for channel, symbol in client.subscribed[:1]:
                    client.emit("message", json.dumps({"event": "data", "channel": channel,
                                                       "data": {"symbol": symbol, "time": stamp}}))


class _FakeWsInner:
    """模擬 SDK WebSocketClient：connect() 空轉等待認證、伺服器關閉後 auth_status 仍是已認證。"""

    def __init__(self, server: _FakeWsServer, behavior: str) -> None:
        self.server = server
        self.behavior = behavior
        self.listeners: Dict[str, List[Callable[..., Any]]] = {}
        self.auth_status = 0
        self.error: Optional[Exception] = None
        self.open = False
        self.subscribed: List[Tuple[str, str]] = []
        self.connect_returned = threading.Event()
        server.clients.append(self)

    def on(self, event: str, listener: Callable[..., Any]) -> None:
        self.listeners.setdefault(event, []).append(listener)

    def emit(self, event: str, *args: Any) -> None:
        handlers = self.listeners.get(event, [])
        if event == "error" and not handlers:
            raise RuntimeError("pyee: error 事件沒有 listener")
        for handler in list(handlers):
            handler(*args)

    def connect(self) -> None:
        try:
            if self.behavior == "unauth":
                raise Exception(SDK_AUTH_ERRORS[0])
            if self.behavior == "hang":
                # 刻意放慢檢查，讓「逾時後立刻 disconnect 把狀態改回 PENDING」的競態每次都會發生。
                while self.auth_status not in (2, SDK_AUTH_FAILED):
                    time.sleep(0.2)
                if self.error is not None:
                    raise self.error
                return
            if self.auth_status == 2:
                return
            self.open = True
            self.auth_status = 2
            self.emit("message", json.dumps({"event": "authenticated", "data": {"message": "Authenticated successfully"}}))
        finally:
            self.connect_returned.set()

    def subscribe(self, params: Mapping[str, Any]) -> None:
        if not self.open:
            raise ConnectionError("socket is already closed.")
        self.server.subscribe(self, params["channel"], list(params.get("symbols") or [params.get("symbol")]))

    def disconnect(self) -> None:
        # 與 SDK 相同：狀態改回 PENDING 並清掉 error。
        was_open = self.open
        self.open = False
        self.auth_status = 0
        self.error = None
        if was_open:
            self.emit("disconnect", 1000, "normal")

    def server_close(self) -> None:
        self.open = False
        self.emit("disconnect", 1006, "")


class _FakeWsWrapper:
    """對應 fubon_neo.adapter.WebSocketStockClientWrapper：屬性寫入不會轉給內層 client。"""

    def __init__(self, inner: _FakeWsInner) -> None:
        self._client = inner

    def subscribe(self, params: Mapping[str, Any]) -> None:
        return self._client.subscribe(params)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


class _FakeApiError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(f"HTTP {status}")
        self.status_code = status
        self.response_text = f'{{"statusCode":{status}}}'


class _FakeRest:
    """REST 假資料：dates 決定各端點回應的日期，trades 依 offset／limit 切頁，可排入一次 429。"""

    def __init__(self, dates: Dict[str, str], trades: Dict[str, List[Dict[str, Any]]],
                 totals: Dict[str, Tuple[int, int]], tradevalues: Dict[str, float]) -> None:
        self.dates = dates
        self.trades_data = trades
        self.totals = totals
        self.tradevalues = tradevalues
        self.calls: Dict[str, int] = {}
        self.fail_next: List[int] = []
        rest = self

        class _Group:
            def __init__(self, handlers: Dict[str, Callable[..., Any]]) -> None:
                self._handlers = handlers

            def __getattr__(self, name: str) -> Callable[..., Any]:
                handler = self._handlers[name]

                def call(**params: Any) -> Any:
                    rest.calls[name] = rest.calls.get(name, 0) + 1
                    if rest.fail_next:
                        raise _FakeApiError(rest.fail_next.pop(0))
                    return handler(**params)
                return call

        self.snapshot = _Group({"quotes": self._quotes})
        self.intraday = _Group({"quote": self._quote, "ticker": self._ticker, "trades": self._trades})

    def _quotes(self, market: str, type: str) -> Dict[str, Any]:
        symbols = [symbol for index, symbol in enumerate(sorted(self.tradevalues)) if (index % 2 == 0) == (market == "TSE")]
        return {"date": self.dates["snapshot"], "market": market,
                "data": [{"symbol": symbol, "tradeValue": self.tradevalues[symbol], "tradeVolume": 1} for symbol in symbols]}

    def _quote(self, symbol: str) -> Dict[str, Any]:
        transaction, volume = self.totals.get(symbol, (0, 0))
        return {"date": self.dates["quote"], "symbol": symbol, "total": {"transaction": transaction, "tradeVolume": volume}}

    def _ticker(self, symbol: str) -> Dict[str, Any]:
        return {"date": self.dates["ticker"], "symbol": symbol, "canDayTrade": True}

    def _trades(self, symbol: str, offset: int, limit: int, sort: str) -> Dict[str, Any]:
        return {"date": self.dates["quote"], "symbol": symbol, "data": self.trades_data.get(symbol, [])[offset:offset + limit]}


def _fake_trades(count: int, day: date, *, after_hours: bool = True) -> List[Dict[str, Any]]:
    base = int(at_time(day, 9, 0).timestamp() * 1_000_000)
    rows = [{"serial": 1000 + index * 7, "time": base + index * 1000, "price": 100.0, "size": 2}
            for index in range(count)]
    if after_hours:
        rows.append({"serial": AFTER_HOURS_SERIAL, "time": int(at_time(day, 14, 30).timestamp() * 1_000_000),
                     "price": 100.0, "size": 5})
    return rows


def _wait_until(condition: Callable[[], bool], timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


def _test_args(root: Path, **overrides: Any) -> argparse.Namespace:
    args = build_parser().parse_args(["intraday", "--root", str(root), "--universe-size", "4",
                                      "--connect-timeout", "0.5", "--ack-timeout", "2", "--backoff-base", "0.05"])
    for key, value in overrides.items():
        setattr(args, key, value)
    return args


def run_self_test() -> Dict[str, Any]:
    checks = 0
    today = _now().date()
    yesterday = today - timedelta(days=1)

    # 1. 訂閱分配：500 檔 books＋2 個指數分到 2 條連線，每條不超過 300，指數在第一條。
    plans = plan_connections([f"{1000 + index}" for index in range(500)], list(DEFAULT_INDICES))
    sizes = [sum(len(symbols) for _, symbols in plan) for plan in plans]
    assert sizes == [251, 251] and plans[0][0] == ("indices", list(DEFAULT_INDICES)), sizes
    assert all(size <= WS_SUBSCRIPTION_CAP for size in sizes)
    try:
        plan_connections([str(index) for index in range(600)], ["IX0001"])
        raise AssertionError("超過 2 × 300 必須拒絕")
    except ValueError:
        pass
    assert plan_connections([], ["IX0001"]) == [[("indices", ["IX0001"])]]
    checks += 1

    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)

        # 2. gzip 分批：最後一批寫到一半被中斷，前面的批次仍完整可讀。
        path = root / "sample.jsonl.gz"
        writer = GzJsonlWriter(path)
        writer.write_batch(['{"a": 1}', '{"a": 2}'])
        writer.write_batch(['{"a": 3}'])
        writer.close()
        lines, truncated = read_gz_lines(path)
        assert lines == ['{"a": 1}', '{"a": 2}', '{"a": 3}'] and not truncated
        path.write_bytes(path.read_bytes()[:-8])
        lines, truncated = read_gz_lines(path)
        assert lines == ['{"a": 1}', '{"a": 2}'] and truncated, (lines, truncated)
        checks += 1

        # 3. 逐筆核對：扣掉 14:30 盤後定價後與 quote.total 相符才算完成；翻頁去重。
        rows = _fake_trades(1200, today)
        paged = page_trades(lambda offset, limit: rows[offset:offset + limit], 500, 50)
        assert (paged["pages"], paged["stop_reason"], len(paged["rows"])) == (3, "SHORT_PAGE", 1201)
        assert trade_check(paged["rows"], {"transaction": 1200, "tradeVolume": 2400})["ok"]
        assert not trade_check(paged["rows"], {"transaction": 1201, "tradeVolume": 2405})["ok"]
        assert not trade_check(paged["rows"], {})["ok"]
        checks += 1

        # 4. 憑證不得出現在事件紀錄；數字原樣保留。
        scrubber = Scrubber(["A123456789", "secret-key", None])
        events = EventLog(root / "events.jsonl", scrubber, echo=False)
        events.emit("ERROR", "login_failed", message="A123456789 secret-key rejected", serial=6612345)
        events.close()
        text = (root / "events.jsonl").read_text(encoding="utf-8")
        assert "A123456789" not in text and "secret-key" not in text and "6612345" in text
        checks += 1

        # 5. REST：429 退避後重試成功；401 重新交換 token；連續 429 超過上限才停止。
        fake_sdk = _FakeSdk()
        fake_rest = _FakeRest({"snapshot": yesterday.isoformat(), "quote": today.isoformat(), "ticker": today.isoformat()},
                              {}, {"2330": (3, 6)}, {"2330": 1.0})
        session = MarketSession(fake_sdk, "speed", rest_factory=lambda token: fake_rest, ws_factory=lambda t, u: None)
        slept: List[float] = []
        events = EventLog(root / "events_rest.jsonl", scrubber, echo=False)
        client = RestClient(session, RateBudget({"intraday": 100}), events, backoff_seconds=60, max_rate_limited=2,
                            sleep=slept.append)
        fake_rest.fail_next = [429, 401]
        assert client.call("intraday", "intraday.quote", symbol="2330")["total"]["transaction"] == 3
        assert slept == [60] and fake_sdk.tokens == 2 and session.refreshes == 1
        fake_rest.fail_next = [429, 429]
        try:
            client.call("intraday", "intraday.quote", symbol="2330")
            raise AssertionError("超過 429 上限必須停止")
        except RestError as exc:
            assert exc.reason == "RATE_LIMITED"
        events.close()
        checks += 1

        # 6. WebSocket：伺服器斷線後以新的 client 重連；連線卡住時逾時並釋放 SDK 的空轉迴圈；
        #    缺口記下斷線前最後一筆與重連後第一筆的來源時間。
        base_us = int(at_time(today, 9, 0).timestamp() * 1_000_000)
        stamps = iter(range(base_us, base_us + 10_000_000, 1000))
        server = _FakeWsServer(lambda: next(stamps))
        behaviors = iter(["ok", "hang", "unauth", "ok"])
        built: List[_FakeWsInner] = []

        def ws_factory(token: str, url: str) -> Any:
            inner = _FakeWsInner(server, next(behaviors, "ok"))
            built.append(inner)
            return _FakeWsWrapper(inner)

        ws_sdk = _FakeSdk()
        session = MarketSession(ws_sdk, "speed", rest_factory=lambda token: fake_rest, ws_factory=ws_factory)
        events = EventLog(root / "events_ws.jsonl", scrubber, echo=False)
        stop = threading.Event()
        writer = GzJsonlWriter(root / "ws_test.jsonl.gz")
        connection = WsConnection("conn1", [("indices", ["IX0001"]), ("books", ["2330", "2317"])], session, writer,
                                  events, stop, day=today, trial_start_ns=time.time_ns() + 3_600_000_000_000,
                                  batch=2, batch_pause=0.0, connect_timeout=0.3, ack_timeout=2.0,
                                  flush_seconds=0.1, backoff_base=0.05)
        connection.start()
        assert _wait_until(lambda: connection.subscribed_once and not connection.missing)
        server.push(base_us + 5_000_000)
        assert _wait_until(lambda: connection.last_source_time == base_us + 5_000_000)
        built[0].server_close()
        assert built[0].auth_status == 2, "伺服器斷線後 SDK 仍是已認證，不能沿用舊物件"
        assert _wait_until(lambda: len(built) >= 4 and connection.generation == 2 and not connection._gap_kind)
        assert built[1].connect_returned.wait(2.0), "卡住的 connect 必須被釋放"
        assert ws_sdk.tokens == 2, "認證失敗後要重新交換 token"
        server.push(base_us + 7_000_000)
        assert _wait_until(lambda: bool(connection.gaps) and connection.gaps[0].get("first_time_after") == base_us + 7_000_000)
        stop.set()
        connection.close(timeout=5)
        gap = connection.gaps[0]
        assert gap["kind"] == "disconnect" and gap["end_recv"] and gap["last_time_before"] == base_us + 5_000_000
        summary = connection.summary()
        assert summary["clients_built"] == 4 and summary["connect_failures"] == 2 and summary["acked"]["books"] == 2
        lines, truncated = read_gz_lines(root / "ws_test.jsonl.gz")
        markers = [json.loads(line)["marker"] for line in lines if '"marker"' in line]
        assert not truncated and any("gap_open" in item for item in markers) and any("gap_close" in item for item in markers)
        assert all(json.loads(line).get("raw") or json.loads(line).get("marker") for line in lines)
        events.close()
        checks += 1

        # 7. 佇列滿：遺失筆數與起訖時間以 marker 記在遺失的位置；日期不符要 fail loud。
        events = EventLog(root / "events_queue.jsonl", scrubber, echo=False)
        writer = GzJsonlWriter(root / "ws_queue.jsonl.gz")
        connection = WsConnection("conn2", [("books", ["2330"])], session, writer, events, threading.Event(),
                                  day=today, trial_start_ns=0, queue_size=2)
        message = json.dumps({"event": "data", "channel": "books", "data": {"symbol": "2330", "time": base_us}})
        for _ in range(5):
            connection.on_message(message)
        assert connection.dropped == 3 and connection.queue.full()
        for _ in range(2):
            connection._handle(connection.queue.get_nowait())
        connection.on_message(message)
        kind, _, marker = connection.queue.get_nowait()
        assert kind == "marker" and marker["gap"]["dropped"] == 3 and marker["gap"]["kind"] == "queue_full"
        connection._handle((kind, 0, marker))
        connection._handle(connection.queue.get_nowait())
        assert connection.gaps[0]["last_time_before"] == base_us and connection.gaps[0]["first_time_after"] == base_us
        stale = int(at_time(yesterday, 10, 0).timestamp() * 1_000_000)
        connection._handle(("raw", 0, json.dumps({"event": "data", "channel": "books",
                                                  "data": {"symbol": "2330", "time": stale}})))
        assert connection.date_mismatch == 1 and events.counts["ERROR"] == 1
        writer.close()
        events.close()
        checks += 1

        # 8. 盤中錄製完整流程（假 SDK）：開盤前快照是前一天時用它決定訂閱清單；09:05 判斷交易日；
        #    結束時寫 manifest 與 ranking.json。
        symbols = {f"{2000 + index}": float(100 - index) for index in range(6)}
        dates = {"snapshot": yesterday.isoformat(), "quote": today.isoformat(), "ticker": today.isoformat()}
        fake_rest = _FakeRest(dates, {}, {}, symbols)
        server = _FakeWsServer(lambda: base_us)
        snapshot_calls = {"count": 0}
        original_quotes = fake_rest._quotes

        def quotes_by_phase(market: str, type: str) -> Dict[str, Any]:
            snapshot_calls["count"] += 1
            dates["snapshot"] = yesterday.isoformat() if snapshot_calls["count"] <= 2 else today.isoformat()
            return original_quotes(market, type)

        fake_rest.snapshot._handlers["quotes"] = quotes_by_phase
        runtime = Runtime(sdk_factory=lambda: (_FakeSdk(), "speed"),
                          credentials={"personal_id": "A123456789", "api_key": "secret-key", "cert_path": "/x/cert.pfx"},
                          rest_factory=lambda token: fake_rest,
                          ws_factory=lambda token, url: _FakeWsWrapper(_FakeWsInner(server, "ok")),
                          install_signals=False, echo=False)
        start = _now()
        schedule = IntradaySchedule(trial_start=start + timedelta(hours=1), snapshot_start=start,
                                    trading_check_at=start, end_at=start + timedelta(seconds=2.5),
                                    snapshot_interval=0.5)
        code = run_intraday(_test_args(root / "intraday"), runtime, schedule)
        day_dir = root / "intraday" / today.isoformat()
        manifest = json.loads(next(day_dir.glob("manifest_intraday_*.json")).read_text(encoding="utf-8"))
        assert code == EXIT_OK and manifest["status"] == "COMPLETE", (code, manifest.get("issues"), manifest["status"])
        assert manifest["universe"]["source"] == "snapshot" and manifest["universe"]["size"] == 4
        assert [sum(conn["requested"].values()) for conn in manifest["connections"]] == [3, 3]
        assert manifest["snapshots"]["rounds"] >= 3 and manifest["snapshots"]["coverage_last"] == 1.0
        assert json.loads((day_dir / "ranking.json").read_text(encoding="utf-8"))["symbols"][0] == "2000"
        for item in day_dir.iterdir():
            content = item.read_bytes()
            assert b"A123456789" not in content and b"secret-key" not in content, item.name
        checks += 1

        # 8b. 單輪快照出現意外資料（tradeValue 不是數字）時只記 ERROR，books 照常錄到結束，不能整個停掉。
        dates = {"snapshot": yesterday.isoformat(), "quote": today.isoformat(), "ticker": today.isoformat()}
        fake_rest = _FakeRest(dates, {}, {}, symbols)
        bad_calls = {"count": 0}
        plain_quotes = fake_rest._quotes

        def quotes_with_bad_round(market: str, type: str) -> Dict[str, Any]:
            bad_calls["count"] += 1
            dates["snapshot"] = yesterday.isoformat() if bad_calls["count"] <= 2 else today.isoformat()
            payload = plain_quotes(market, type)
            if bad_calls["count"] == 3:
                payload["data"].append({"symbol": "2999", "tradeValue": "abc"})
            return payload

        fake_rest.snapshot._handlers["quotes"] = quotes_with_bad_round
        runtime.rest_factory = lambda token: fake_rest
        start = _now()
        schedule = IntradaySchedule(trial_start=start + timedelta(hours=1), snapshot_start=start,
                                    trading_check_at=start, end_at=start + timedelta(seconds=2.0),
                                    snapshot_interval=0.5)
        code = run_intraday(_test_args(root / "intraday_bad"), runtime, schedule)
        manifest = json.loads(next((root / "intraday_bad" / today.isoformat()).glob("manifest_intraday_*.json"))
                              .read_text(encoding="utf-8"))
        assert code == EXIT_ISSUES and manifest["status"] == "COMPLETE", (code, manifest["status"])
        assert manifest["snapshots"]["round_errors"] == 1 and manifest["snapshots"]["rounds"] >= 2
        assert all(conn["file"]["lines"] > 0 and not conn["gaps"] for conn in manifest["connections"])
        checks += 1

        # 9. 非交易日：09:05 時快照與 quote 都不是今天，寫 NON_TRADING_DAY 後結束，結束代碼 0。
        holiday = {"snapshot": yesterday.isoformat(), "quote": yesterday.isoformat(), "ticker": yesterday.isoformat()}
        fake_rest = _FakeRest(holiday, {}, {}, symbols)
        runtime.rest_factory = lambda token: fake_rest
        schedule = IntradaySchedule(trial_start=start, snapshot_start=_now(), trading_check_at=_now(),
                                    end_at=_now() + timedelta(seconds=30), snapshot_interval=0.5)
        began = time.monotonic()
        code = run_intraday(_test_args(root / "holiday"), runtime, schedule)
        manifest = json.loads(next((root / "holiday" / today.isoformat()).glob("manifest_intraday_*.json"))
                              .read_text(encoding="utf-8"))
        assert code == EXIT_OK and manifest["status"] == "NON_TRADING_DAY" and time.monotonic() - began < 15
        checks += 1

        # 10. 補抓：429 退避後繼續；quote.total 不符的股票標記 mismatch；重跑只補未完成的股票；
        #     日期已換到隔天時停止，不把隔天資料記成當天。
        totals = {"2000": (1200, 2400), "2001": (10, 20), "2002": (0, 0)}
        trades = {"2000": _fake_trades(1200, today), "2001": _fake_trades(9, today)}
        backfill_dates = {"snapshot": today.isoformat(), "quote": today.isoformat(), "ticker": today.isoformat()}
        fake_rest = _FakeRest(backfill_dates, trades, totals, {"2000": 3.0, "2001": 2.0, "2002": 1.0})
        fake_rest.fail_next = [429]
        slept = []
        runtime = Runtime(sdk_factory=lambda: (_FakeSdk(), "speed"),
                          credentials={"personal_id": "A123456789", "api_key": "secret-key", "cert_path": "/x/cert.pfx"},
                          rest_factory=lambda token: fake_rest, ws_factory=lambda token, url: None,
                          now=lambda: at_time(today, 14, 40), sleep=slept.append, install_signals=False, echo=False)
        args = build_parser().parse_args(["backfill", "--root", str(root / "backfill")])
        code = run_backfill(args, runtime)
        state = json.loads((root / "backfill" / today.isoformat() / "backfill_state.json").read_text(encoding="utf-8"))
        assert code == EXIT_ISSUES and slept == [60.0]
        assert {symbol: entry["status"] for symbol, entry in state["symbols"].items()} == {
            "2000": "verified", "2001": "mismatch", "2002": "verified"}, state["symbols"]
        assert state["symbols"]["2000"]["pages"] == 3 and state["symbols"]["2002"]["pages"] == 0
        trades["2001"] = _fake_trades(10, today)
        fake_rest.calls.clear()
        runtime.now = lambda: at_time(today, 18, 0)
        code = run_backfill(args, runtime)
        state = json.loads((root / "backfill" / today.isoformat() / "backfill_state.json").read_text(encoding="utf-8"))
        assert code == EXIT_OK and state["symbols"]["2001"]["attempts"] == 2
        assert fake_rest.calls.get("quote") == 1 and "ticker" not in fake_rest.calls, fake_rest.calls
        manifests = sorted((root / "backfill" / today.isoformat()).glob("manifest_backfill_*.json"))
        assert json.loads(manifests[-1].read_text(encoding="utf-8"))["status"] == "COMPLETE"
        rolled = {"snapshot": today.isoformat(), "quote": (today + timedelta(days=1)).isoformat(),
                  "ticker": today.isoformat()}
        fake_rest = _FakeRest(rolled, trades, totals, {"2000": 3.0})
        runtime.rest_factory = lambda token: fake_rest
        args = build_parser().parse_args(["backfill", "--root", str(root / "rolled")])
        code = run_backfill(args, runtime)
        manifest = json.loads(next((root / "rolled" / today.isoformat()).glob("manifest_backfill_*.json"))
                              .read_text(encoding="utf-8"))
        assert code == EXIT_ISSUES and manifest["status"] == "ROLLED_OVER" and manifest["trades"] == {}
        # 只有一個市場的快照成功時，股票清單只剩一半，不能判定完成。
        fake_rest = _FakeRest(backfill_dates, trades, totals, {"2000": 3.0, "2001": 2.0})
        fake_rest.fail_next = [500]
        runtime.rest_factory = lambda token: fake_rest
        args = build_parser().parse_args(["backfill", "--root", str(root / "half")])
        code = run_backfill(args, runtime)
        manifest = json.loads(next((root / "half" / today.isoformat()).glob("manifest_backfill_*.json"))
                              .read_text(encoding="utf-8"))
        assert code == EXIT_ISSUES and manifest["status"] == "SNAPSHOT_FAILED", manifest["status"]
        assert default_backfill_date(at_time(today, 2, 0)) == yesterday
        assert default_backfill_date(at_time(today, 14, 40)) == today
        checks += 1

    # 11. 唯讀保證：本檔不得出現下單、帳務、期權或委託回呼的 SDK 入口。
    source = Path(__file__).read_text(encoding="utf-8")
    forbidden = ["sdk." + "stock", "sdk." + "accounting", "sdk." + "futopt", "set_" + "on_", "place_" + "order"]
    hits = [token for token in forbidden if token in source]
    assert not hits, hits
    checks += 1

    return {"ok": True, "checks": checks, "sdk_required": False, "network_calls": False,
            "read_only_guard": "原始碼不得出現下單、帳務、期權與委託回呼入口"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="富邦行情唯讀錄製（正式執行請用 .venv/bin/python）")
    parser.add_argument("command", nargs="?", choices=("intraday", "backfill"), help="盤中錄製或收盤後補抓")
    parser.add_argument("--self-test", action="store_true", help="執行完全離線自我測試（不需 SDK）")
    parser.add_argument("--json", action="store_true", help="以 JSON 顯示自我測試結果")
    parser.add_argument("--root", default=DEFAULT_ROOT, help="資料根目錄（每天一個子資料夾）")
    parser.add_argument("--universe-size", type=int, default=500, help="books 訂閱檔數（前一交易日成交值排名）")
    parser.add_argument("--indices", nargs="*", default=list(DEFAULT_INDICES), help="WebSocket 訂閱的指數代號")
    parser.add_argument("--date", help="backfill 的目標交易日（YYYY-MM-DD）；預設 14:35 後為今天，之前為昨天")
    parser.add_argument("--page-cap", type=int, default=400, help="單檔逐筆翻頁上限（每頁 500 筆）")
    parser.add_argument("--max-consecutive-errors", type=int, default=20, help="補抓連續錯誤達此數即停止本次執行")
    parser.add_argument("--connect-timeout", type=float, default=20.0, help="WebSocket 連線與認證逾時秒數")
    parser.add_argument("--ack-timeout", type=float, default=30.0, help="等待訂閱確認的秒數")
    parser.add_argument("--queue-size", type=int, default=200_000, help="每條連線的訊息佇列上限")
    parser.add_argument("--backoff-base", type=float, default=1.0, help="WebSocket 重連的起始等待秒數（每次加倍，最多 60 秒）")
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
        return EXIT_OK
    if not args.command:
        build_parser().error("請指定 intraday 或 backfill，或使用 --self-test")
    # 資料與事件紀錄只給本帳號讀取。
    os.umask(0o077)
    runtime = Runtime(sdk_factory=_real_sdk, credentials=load_credentials())
    if args.command == "intraday":
        return run_intraday(args, runtime)
    return run_backfill(args, runtime)


if __name__ == "__main__":
    code = main()
    sys.stdout.flush()
    # SDK 的 WebSocket 執行緒不是 daemon；資料與 manifest 已在 run_* 內寫完，直接結束避免卡住。
    os._exit(code)
