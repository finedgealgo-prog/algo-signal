from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Literal

from bson import ObjectId
from pydantic import BaseModel

from features.mongo_data import MongoData

log = logging.getLogger(__name__)

STOCKS_COLLECTION = "scanner_stocks_list"
EQUITY_POSITIONS_COLLECTION = "signal_equity_paper_positions"
HISTORY_COLLECTION = "scanner_stock_historical_data"

# Local copies of three helpers get_equity_quotes needs, originally
# algo.scanner's own api.py (_get_dhan_equity_sec_id, _fetch_dhan_market_data)
# and scanner/service.py (_load_latest_closes) — duplicated here (not
# imported from algo.scanner) so this service has zero import-time or
# runtime dependency on that one, per the "signals must work fully alone"
# requirement. Kept deliberately minimal versions: _get_dhan_equity_sec_id's
# source function (_get_dhan_fno_master) also builds a whole options-chain
# master for the scanner's own option-chain features, which get_equity_quotes
# never needs — this only extracts the plain symbol -> equity security id map.
_DHAN_SCRIP_MASTER_CACHE: dict = {}   # {"rows": [...], "date": "YYYY-MM-DD"}
_EQUITY_SEC_ID_CACHE: dict = {}       # {"ids": {symbol: sec_id}, "date": "YYYY-MM-DD"}
_DHAN_MARKET_DATA_LAST_GOOD: dict = {}  # {"NSE_EQ:<sec_id>": {ltp, oi, bid, ask, prev_close}}


def _get_dhan_scrip_master_rows() -> list[dict]:
    """Raw Dhan scrip master CSV rows (~30MB file), downloaded once per calendar
    day — same source/caching approach as algo.scanner's own copy of this
    function, duplicated (not shared) so this service never imports scanner
    code at all."""
    import csv
    import io

    import requests

    today_str = datetime.now().strftime("%Y-%m-%d")
    if _DHAN_SCRIP_MASTER_CACHE.get("rows") and _DHAN_SCRIP_MASTER_CACHE.get("date") == today_str:
        return _DHAN_SCRIP_MASTER_CACHE["rows"]

    resp = requests.get("https://images.dhan.co/api-data/api-scrip-master.csv", timeout=30)
    resp.raise_for_status()
    rows = list(csv.DictReader(io.StringIO(resp.text)))
    _DHAN_SCRIP_MASTER_CACHE["rows"] = rows
    _DHAN_SCRIP_MASTER_CACHE["date"] = today_str
    return rows


def _get_dhan_equity_sec_id(symbol: str) -> str:
    """Return the NSE equity security ID for a stock symbol from Dhan's CSV,
    cached once per calendar day (equity ids don't change intraday)."""
    today_str = datetime.now().strftime("%Y-%m-%d")
    if _EQUITY_SEC_ID_CACHE.get("date") != today_str:
        equity_ids: dict[str, str] = {}
        _deriv_types = {"OPTSTK", "OPTIDX", "FUTSTK", "FUTIDX", "FUTCUR", "OPTCUR", "FUTCOM", "OPTFUT"}
        for row in _get_dhan_scrip_master_rows():
            inst = row.get("SEM_INSTRUMENT_NAME", "").strip()
            exch = row.get("SEM_EXM_EXCH_ID", "").strip()
            sec_id = row.get("SEM_SMST_SECURITY_ID", "").strip()
            ts = row.get("SEM_TRADING_SYMBOL", "").strip()
            if exch == "NSE" and inst not in _deriv_types and ts and sec_id:
                sym = ts.split("-")[0].strip()
                if sym and sym not in equity_ids:
                    equity_ids[sym] = sec_id
        _EQUITY_SEC_ID_CACHE["ids"] = equity_ids
        _EQUITY_SEC_ID_CACHE["date"] = today_str
    return str(_EQUITY_SEC_ID_CACHE.get("ids", {}).get(symbol.strip().upper()) or "")


def _fetch_dhan_market_data(segment: str, sec_ids: list[int], db) -> dict[str, dict]:
    """Fetch LTP + OI + best bid/ask from Dhan /marketfeed/quote for a list of
    security IDs. Returns {str(sec_id): {"ltp", "oi", "bid", "ask", "prev_close"}}.
    Verbatim copy of algo.scanner's own function (WS-first + last-good
    fallback) — only depends on the shared features/ module, so it's safe to
    duplicate without drift risk beyond the broker behavior itself changing."""
    if not sec_ids:
        return {}
    raw_db = db._db if hasattr(db, "_db") else db
    cfg = raw_db["kite_market_config"].find_one({"broker": "dhan", "enabled": True}) or {}
    access_token = str(cfg.get("access_token") or "").strip()
    client_id = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
    if not access_token or not client_id:
        return {}

    result: dict[str, dict] = {}

    try:
        from features.dhan_ticker import dhan_ticker_manager as _dtm  # type: ignore
        for sid in sec_ids:
            sid_str = str(sid)
            ws_ltp = float(_dtm.ltp_map.get(sid_str) or 0)
            if ws_ltp > 0:
                cached = _DHAN_MARKET_DATA_LAST_GOOD.get(f"{segment}:{sid_str}") or {}
                result[sid_str] = {
                    "ltp": ws_ltp,
                    "oi": int(_dtm.oi_map.get(sid_str) or cached.get("oi", 0)),
                    "bid": cached.get("bid", 0.0),
                    "ask": cached.get("ask", 0.0),
                    "prev_close": cached.get("prev_close", 0.0),
                }
    except Exception:
        pass

    missing = [sid for sid in sec_ids if str(sid) not in result]
    if missing:
        from features.broker_gateway import dhan_quote_post_blocking

        _BATCH = 500  # Dhan /quote supports up to 1000 per segment
        batches = [missing[i: i + _BATCH] for i in range(0, len(missing), _BATCH)]

        for batch in batches:
            for _attempt in range(3):
                try:
                    r = dhan_quote_post_blocking({segment: batch}, access_token, client_id, timeout=15.0)
                    if r is None:
                        continue
                    if r.status_code == 200:
                        raw = r.json()
                        data = (raw.get("data") or raw).get(segment) or {}
                        for sid, info in data.items():
                            if not isinstance(info, dict):
                                continue
                            depth = info.get("depth") or {}
                            buy_levels = depth.get("buy") or []
                            sell_levels = depth.get("sell") or []
                            entry = {
                                "ltp": float(info.get("last_price") or 0),
                                "oi": int(info.get("oi") or 0),
                                "bid": float((buy_levels[0] or {}).get("price") or 0) if buy_levels else 0.0,
                                "ask": float((sell_levels[0] or {}).get("price") or 0) if sell_levels else 0.0,
                                "prev_close": float((info.get("ohlc") or {}).get("close") or 0),
                            }
                            result[str(sid)] = entry
                            if entry["ltp"] > 0:
                                _DHAN_MARKET_DATA_LAST_GOOD[f"{segment}:{sid}"] = entry
                        break
                    else:
                        log.warning("[DHAN QUOTE] segment=%s status=%d attempt=%d body=%s",
                                    segment, r.status_code, _attempt, r.text[:200])
                except Exception as _e:
                    log.warning("[DHAN QUOTE] error=%s attempt=%d", _e, _attempt)

    for sid in sec_ids:
        sid_str = str(sid)
        if sid_str not in result or not result[sid_str].get("ltp"):
            cached = _DHAN_MARKET_DATA_LAST_GOOD.get(f"{segment}:{sid_str}")
            if cached:
                result[sid_str] = cached

    return result


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if isinstance(value, str):
            value = value.strip().replace(",", "").replace("%", "")
        return float(value)
    except (TypeError, ValueError):
        return default


def _load_latest_closes(symbols: list[str]) -> dict[str, float]:
    """Verbatim copy of algo.scanner/scanner/service.py's function — reads the
    same shared scanner_stock_historical_data collection (populated by the
    scanner's own daily EOD sync, running in that separate process), only
    duplicated here to avoid importing scanner.service itself."""
    if not symbols:
        return {}
    db = MongoData()._db
    rows = list(
        db[HISTORY_COLLECTION].find(
            {"h_symbol": {"$in": symbols}},
            {"_id": 0, "h_symbol": 1, "ch_timestamp": 1, "ch_closing_price": 1},
        ).sort([("h_symbol", 1), ("ch_timestamp", -1)])
    )
    close_map: dict[str, float] = {}
    for row in rows:
        symbol = str(row.get("h_symbol") or "").strip()
        if not symbol or symbol in close_map:
            continue
        close_map[symbol] = round(_safe_float(row.get("ch_closing_price")), 2)
    return close_map


class EquityOrderIn(BaseModel):
    symbol: str
    side: Literal["BUY", "SELL"]
    quantity: int
    product: Literal["MIS", "CNC"] = "MIS"


def _db():
    return MongoData()._db


def _now_iso() -> str:
    return datetime.now().isoformat()


def search_equity_symbols(query: str, limit: int = 20) -> list[dict[str, Any]]:
    q = query.strip()
    if not q:
        return []
    db = _db()
    rows = db[STOCKS_COLLECTION].find(
        {"$or": [
            {"symbol": {"$regex": f"^{q}", "$options": "i"}},
            {"company_name": {"$regex": q, "$options": "i"}},
        ]},
        {"_id": 0, "symbol": 1, "company_name": 1},
    ).limit(limit)
    return [
        {"symbol": row.get("symbol", ""), "company_name": row.get("company_name") or row.get("symbol", "")}
        for row in rows
    ]


def get_equity_quotes(symbols: list[str]) -> dict[str, dict[str, float]]:
    """symbol -> {ltp, prev_close, change_pct}. Reuses the same Dhan NSE_EQ helpers
    execution_socket.py's stock-underlying pricing branch already relies on
    (_get_dhan_equity_sec_id / _fetch_dhan_market_data), so no new Dhan wiring here.

    prev_close deliberately does NOT come from that Dhan quote's own
    info['prev_close'] (sourced from ohlc.close) — confirmed elsewhere
    (execution_socket.py's _fetch_dhan_index_quotes, same NSE_EQ quirk) that
    Dhan's ohlc.close mirrors the live price all day for cash-equity quotes,
    which would make change_pct round to ~0.00% on every refresh. Using the
    scanner's own daily EOD sync (_load_latest_closes, scanner_stock_historical_data)
    gives the real previous-trading-day close instead.
    """
    db = _db()
    symbols = [s.strip().upper() for s in symbols if s.strip()]
    sec_id_by_symbol = {s: sec_id for s in symbols if (sec_id := _get_dhan_equity_sec_id(s))}
    if not sec_id_by_symbol:
        return {}

    quote_by_sec_id = _fetch_dhan_market_data("NSE_EQ", [int(v) for v in sec_id_by_symbol.values()], db)
    prev_close_by_symbol = _load_latest_closes(list(sec_id_by_symbol.keys()))

    result: dict[str, dict[str, float]] = {}
    for symbol, sec_id in sec_id_by_symbol.items():
        info = quote_by_sec_id.get(str(sec_id))
        if not info or not info.get("ltp"):
            continue
        ltp = float(info["ltp"])
        prev_close = float(prev_close_by_symbol.get(symbol) or 0)
        change_pct = ((ltp - prev_close) / prev_close * 100) if prev_close > 0 else 0.0
        result[symbol] = {"ltp": ltp, "prev_close": prev_close, "change_pct": change_pct}
    return result


def _require_ltp(symbol: str) -> float:
    quotes = get_equity_quotes([symbol])
    quote = quotes.get(symbol.strip().upper())
    if not quote:
        raise ValueError(f"No live quote available for {symbol}")
    return quote["ltp"]


def _serialize_position(doc: dict[str, Any]) -> dict[str, Any]:
    doc = dict(doc)
    doc["id"] = str(doc.pop("_id"))
    doc.pop("user_id", None)
    return doc


def _signed_pnl(side: str, entry_price: float, exit_price: float, quantity: float) -> float:
    direction = 1 if side == "BUY" else -1
    return (exit_price - entry_price) * quantity * direction


def place_equity_order(user_id: str, order: EquityOrderIn) -> dict[str, Any]:
    symbol = order.symbol.strip().upper()
    if order.quantity <= 0:
        raise ValueError("quantity must be positive")
    ltp = _require_ltp(symbol)
    db = _db()
    col = db[EQUITY_POSITIONS_COLLECTION]

    existing = col.find_one({"user_id": user_id, "symbol": symbol, "exited": False})

    if not existing:
        doc = {
            "user_id": user_id,
            "symbol": symbol,
            "side": order.side,
            "quantity": order.quantity,
            "entry_price": ltp,
            "entry_time": _now_iso(),
            "product": order.product,
            "exited": False,
            "exit_price": None,
            "exit_time": None,
            "realized_pnl": 0.0,
        }
        inserted = col.insert_one(doc)
        doc["_id"] = inserted.inserted_id
        return _serialize_position(doc)

    if existing["side"] == order.side:
        new_quantity = existing["quantity"] + order.quantity
        new_avg_price = (
            existing["entry_price"] * existing["quantity"] + ltp * order.quantity
        ) / new_quantity
        col.update_one(
            {"_id": existing["_id"]},
            {"$set": {"quantity": new_quantity, "entry_price": new_avg_price}},
        )
        existing["quantity"] = new_quantity
        existing["entry_price"] = new_avg_price
        return _serialize_position(existing)

    # Opposite side of an open position — reduce, close, or close-and-flip.
    if order.quantity < existing["quantity"]:
        realized = _signed_pnl(existing["side"], existing["entry_price"], ltp, order.quantity)
        remaining_qty = existing["quantity"] - order.quantity
        col.update_one(
            {"_id": existing["_id"]},
            {"$set": {"quantity": remaining_qty}, "$inc": {"realized_pnl": realized}},
        )
        existing["quantity"] = remaining_qty
        existing["realized_pnl"] = existing.get("realized_pnl", 0.0) + realized
        return _serialize_position(existing)

    realized = _signed_pnl(existing["side"], existing["entry_price"], ltp, existing["quantity"])
    col.update_one(
        {"_id": existing["_id"]},
        {"$set": {"exited": True, "exit_price": ltp, "exit_time": _now_iso()}, "$inc": {"realized_pnl": realized}},
    )

    leftover_qty = order.quantity - existing["quantity"]
    if leftover_qty == 0:
        existing["exited"] = True
        existing["exit_price"] = ltp
        existing["realized_pnl"] = existing.get("realized_pnl", 0.0) + realized
        return _serialize_position(existing)

    flipped = {
        "user_id": user_id,
        "symbol": symbol,
        "side": order.side,
        "quantity": leftover_qty,
        "entry_price": ltp,
        "entry_time": _now_iso(),
        "product": order.product,
        "exited": False,
        "exit_price": None,
        "exit_time": None,
        "realized_pnl": 0.0,
    }
    inserted = col.insert_one(flipped)
    flipped["_id"] = inserted.inserted_id
    return _serialize_position(flipped)


def list_equity_positions(user_id: str) -> dict[str, list[dict[str, Any]]]:
    db = _db()
    col = db[EQUITY_POSITIONS_COLLECTION]

    open_docs = list(col.find({"user_id": user_id, "exited": False}))
    closed_docs = list(
        col.find({"user_id": user_id, "exited": True}).sort("exit_time", -1).limit(50)
    )

    quotes = get_equity_quotes([doc["symbol"] for doc in open_docs]) if open_docs else {}

    open_positions = []
    for doc in open_docs:
        serialized = _serialize_position(doc)
        quote = quotes.get(doc["symbol"])
        ltp = quote["ltp"] if quote else doc["entry_price"]
        serialized["ltp"] = ltp
        serialized["unrealized_pnl"] = _signed_pnl(doc["side"], doc["entry_price"], ltp, doc["quantity"])
        open_positions.append(serialized)

    closed_positions = [_serialize_position(doc) for doc in closed_docs]
    return {"open": open_positions, "closed": closed_positions}


def exit_equity_position(user_id: str, position_id: str) -> dict[str, Any]:
    db = _db()
    col = db[EQUITY_POSITIONS_COLLECTION]
    doc = col.find_one({"_id": ObjectId(position_id), "user_id": user_id, "exited": False})
    if not doc:
        raise ValueError("Open position not found")

    ltp = _require_ltp(doc["symbol"])
    realized = _signed_pnl(doc["side"], doc["entry_price"], ltp, doc["quantity"])
    col.update_one(
        {"_id": doc["_id"]},
        {"$set": {"exited": True, "exit_price": ltp, "exit_time": _now_iso()}, "$inc": {"realized_pnl": realized}},
    )
    doc["exited"] = True
    doc["exit_price"] = ltp
    doc["realized_pnl"] = doc.get("realized_pnl", 0.0) + realized
    return _serialize_position(doc)
