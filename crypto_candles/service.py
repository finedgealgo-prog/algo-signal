"""
crypto_candles/service.py
─────────────────────────
Delta Exchange 1-minute candles -> Mongo, served back to the Signal chart.

Same split as algo.signals: backend only stores/serves OHLCV bars; the chart
frontend computes indicators and runs the indicator backtest itself
(Chart.tsx backtestConditions). Nothing heavy runs on the server.

Collection `crypto_candles_1m`: one doc per (symbol, minute), `ts` = bar open
in UTC, unique index (symbol, ts) so every re-sync is idempotent. Only 1m is
stored; other timeframes are bucketed inside Mongo ($dateTrunc) on read, so
only the final bars cross the wire, never the raw 1m rows.

Delta /v2/history/candles (public, verified 2026-11-24): max 4000 rows per
call (wider window silently returns only the newest 4000), rows newest-first,
`time` in unix seconds, ~2 years of 1m history for BTCUSD/ETHUSD.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from datetime import datetime, timezone

import requests
from pymongo import ASCENDING, DESCENDING, UpdateOne

from features.mongo_data import MongoData

log = logging.getLogger(__name__)

COLLECTION = "crypto_candles_1m"
DELTA_CANDLES_URL = "https://api.india.delta.exchange/v2/history/candles"
PAGE_MINUTES = 4000
MAX_BACKFILL_DAYS = 730
MAX_BARS_PER_CALL = 5000  # chart pages by from/to; caps one response's size
WATCH_SYMBOLS = [s.strip().upper() for s in os.getenv("SIGNALS_CRYPTO_SYMBOLS", "BTCUSD,ETHUSD").split(",") if s.strip()]

# chart resolution code -> ($dateTrunc unit, binSize, minutes per bar)
RESOLUTIONS = {
    "1": ("minute", 1, 1), "3": ("minute", 3, 3), "5": ("minute", 5, 5),
    "15": ("minute", 15, 15), "30": ("minute", 30, 30), "60": ("hour", 1, 60),
    "120": ("hour", 2, 120), "240": ("hour", 4, 240), "360": ("hour", 6, 360),
    "480": ("hour", 8, 480), "720": ("hour", 12, 720), "1D": ("day", 1, 1440),
}

_db = None
_session = requests.Session()
_locks: dict[str, threading.Lock] = {}
_backfill_jobs: dict[str, dict] = {}


def _col():
    global _db
    if _db is None:
        _db = MongoData()._db
        _db[COLLECTION].create_index([("symbol", ASCENDING), ("ts", ASCENDING)], unique=True)
    return _db[COLLECTION]


def _lock(symbol: str) -> threading.Lock:
    return _locks.setdefault(symbol, threading.Lock())


# ── Delta fetch + store ───────────────────────────────────────────────────

def _fetch_page(symbol: str, start: int, end: int) -> list[dict]:
    for attempt in range(3):
        try:
            resp = _session.get(DELTA_CANDLES_URL, timeout=20, params={
                "symbol": symbol, "resolution": "1m", "start": start, "end": end})
            if resp.status_code == 429:
                time.sleep(2 * (attempt + 1))
                continue
            resp.raise_for_status()
            return resp.json().get("result") or []
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(1 + attempt)
    return []


def _store_range(symbol: str, start: int, end: int) -> int:
    """Fetch [start, end] (unix s) from Delta page by page and upsert.
    Returns rows written; stops early if Delta has no data that far back."""
    written = 0
    page_end = end
    while page_end >= start:
        page_start = max(start, page_end - (PAGE_MINUTES - 1) * 60)
        rows = _fetch_page(symbol, page_start, page_end)
        ops = [
            UpdateOne(
                {"symbol": symbol, "ts": datetime.fromtimestamp(int(r["time"]), tz=timezone.utc)},
                {"$set": {"open": float(r["open"]), "high": float(r["high"]), "low": float(r["low"]),
                          "close": float(r["close"]), "volume": float(r.get("volume") or 0)}},
                upsert=True,
            )
            for r in rows
            if r.get("time") is not None and r.get("close") is not None and page_start <= int(r["time"]) <= page_end
        ]
        if ops:
            res = _col().bulk_write(ops, ordered=False)
            written += res.upserted_count + res.modified_count
        elif page_end < end:
            break  # older than Delta's history
        page_end = page_start - 60
        time.sleep(0.25)  # gentle on Delta's public endpoint
    return written


def _edge(symbol: str, direction: int) -> int | None:
    doc = _col().find_one({"symbol": symbol}, {"ts": 1}, sort=[("ts", direction)])
    if not doc:
        return None
    ts = doc["ts"]
    return int((ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)).timestamp())


def _last_closed_minute() -> int:
    return int(time.time()) // 60 * 60 - 60


def sync_latest(symbol: str, default_days: int = 7) -> int:
    """Top up from the last stored bar to the last CLOSED minute (the forming
    minute is never stored, so stored bars never change later)."""
    lock = _lock(symbol)
    if not lock.acquire(blocking=False):
        return 0  # backfill running for this symbol
    try:
        end = _last_closed_minute()
        last = _edge(symbol, DESCENDING)
        start = last + 60 if last else end - default_days * 86400
        return _store_range(symbol, start, end) if start <= end else 0
    finally:
        lock.release()


def _run_backfill(symbol: str, days: int) -> None:
    job = _backfill_jobs[symbol]
    lock = _lock(symbol)
    with lock:
        try:
            end = _last_closed_minute()
            start = end - days * 86400
            first, last = _edge(symbol, ASCENDING), _edge(symbol, DESCENDING)
            written = 0
            if first is None:
                written += _store_range(symbol, start, end)
            else:
                if last < end:
                    written += _store_range(symbol, last + 60, end)
                if first > start:
                    written += _store_range(symbol, start, first - 60)
            job.update(state="done", written=written)
        except Exception as exc:
            log.exception("[crypto_candles] backfill failed for %s", symbol)
            job.update(state="error", error=str(exc))
        job["finished_at"] = datetime.now(timezone.utc).isoformat()


def start_backfill(symbol: str, days: int) -> dict:
    symbol = symbol.strip().upper()
    days = max(1, min(int(days), MAX_BACKFILL_DAYS))
    if _backfill_jobs.get(symbol, {}).get("state") == "running":
        return {"status": "already_running", **_backfill_jobs[symbol]}
    _backfill_jobs[symbol] = {"symbol": symbol, "days": days, "state": "running",
                              "started_at": datetime.now(timezone.utc).isoformat()}
    threading.Thread(target=_run_backfill, args=(symbol, days), daemon=True).start()
    return {"status": "started", "symbol": symbol, "days": days}


def get_status() -> dict:
    symbols = sorted(set(WATCH_SYMBOLS) | set(_col().distinct("symbol")))
    coverage = []
    for s in symbols:
        first, last = _edge(s, ASCENDING), _edge(s, DESCENDING)
        # count = minutes between edges + 1 (cheap; avoids a full index count)
        coverage.append({"symbol": s, "first": first, "last": last,
                         "approx_bars": (last - first) // 60 + 1 if first else 0})
    return {"watch_symbols": WATCH_SYMBOLS, "coverage": coverage, "backfill_jobs": list(_backfill_jobs.values())}


def live_sync_loop(stop: threading.Event) -> None:
    """Runs in one daemon thread: every minute, 1 Delta call per watched symbol."""
    while not stop.is_set():
        for sym in WATCH_SYMBOLS:
            try:
                sync_latest(sym)
            except Exception:
                log.exception("[crypto_candles] live sync failed for %s", sym)
        stop.wait(65 - time.time() % 60)  # ~5s after each minute closes


# ── Chart read ────────────────────────────────────────────────────────────

def get_chart_bars(symbol: str, resolution: str, from_ts: int, to_ts: int | None = None) -> dict:
    """Bars for the Signal chart, same response shape as features.chart_data.
    get_symbol_historical_chart_bars ({status, bars:[{time ms, open, high,
    low, close, volume}], range, partial}). `from`/`to` in unix seconds, UTC
    buckets. Over MAX_BARS_PER_CALL the newest bars are kept and
    partial=True, so the chart pages back with an earlier `to`."""
    symbol = symbol.strip().upper()
    resolution = "1D" if str(resolution).strip().upper() in ("1D", "D") else str(resolution).strip()
    if resolution not in RESOLUTIONS:
        raise ValueError(f"Unsupported resolution '{resolution}'. Use one of {list(RESOLUTIONS)}")
    unit, bin_size, minutes = RESOLUTIONS[resolution]
    to_ts = int(to_ts or time.time())
    from_ts = int(from_ts)
    if from_ts > to_ts:
        raise ValueError("'from' must be less than or equal to 'to'.")
    effective_from = max(from_ts, to_ts - MAX_BARS_PER_CALL * minutes * 60)

    match = {"symbol": symbol, "ts": {
        "$gte": datetime.fromtimestamp(effective_from, tz=timezone.utc),
        "$lte": datetime.fromtimestamp(to_ts, tz=timezone.utc)}}
    if minutes == 1:
        pipeline = [{"$match": match}, {"$sort": {"ts": 1}}, {"$project": {"_id": 0, "symbol": 0}}]
    else:
        pipeline = [
            {"$match": match},
            {"$sort": {"ts": 1}},
            {"$group": {
                "_id": {"$dateTrunc": {"date": "$ts", "unit": unit, "binSize": bin_size, "timezone": "UTC"}},
                "open": {"$first": "$open"}, "high": {"$max": "$high"}, "low": {"$min": "$low"},
                "close": {"$last": "$close"}, "volume": {"$sum": "$volume"}}},
            {"$sort": {"_id": 1}},
        ]
    bars = []
    for d in _col().aggregate(pipeline, allowDiskUse=False):
        ts = d.get("ts") or d["_id"]
        ts = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
        bars.append({"time": int(ts.timestamp()) * 1000, "open": d["open"], "high": d["high"],
                     "low": d["low"], "close": d["close"], "volume": d.get("volume") or 0})
    return {
        "status": "success", "i_symbol": symbol, "symbol_type": "crypto",
        "resolution": resolution, "broker": "delta", "bars": bars,
        "range": {"from": effective_from, "to": to_ts},
        "partial": effective_from != from_ts,
    }
