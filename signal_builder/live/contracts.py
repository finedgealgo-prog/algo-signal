"""
Resolves one strategy leg (PositionType/InstrumentKind/ExpiryKind/
StrikeParameter/LotConfig — the same fields backtest_engine.py's leg loop
reads) into a concrete, currently-tradeable option contract: expiry, strike,
lot-adjusted quantity, live LTP, and (for Dhan) the broker's own
security_id/exchange_segment.

Every piece here is a thin, read-only reuse of what algo.trade's own live
engine already resolves contracts with (shared/features/live_option_chain.py,
live_order_manager.py, mongo_data.py) — none of it writes to algo_trades or
any collection algo.trade's supervisor polls, and none of it needs an
algo_trades trade/leg document; everything is passed as plain scalars.

_resolve_expiry_from_tokens is a sync reimplementation (not a reuse) of
shared/features/async_entry_engine.py's `_async_resolve_expiry_from_tokens` —
that one needs an async motor db handle, which algo.signals doesn't run;
the query itself is a simple distinct() over active_option_tokens, safe and
small enough to duplicate rather than pull in an async Mongo driver just for
this one lookup.
"""

from __future__ import annotations

from itertools import groupby
from typing import Any

from features.dhan_broker import _is_dhan_doc
from features.live_option_chain import fetch_full_chain, select_strike_live
from features.mongo_data import MongoData


def _active_feed_broker(db) -> str:
    cfg = db._db["kite_market_config"].find_one({"enabled": True}, {"broker": 1}) or {}
    return str(cfg.get("broker") or "kite").strip().lower()


def resolve_expiry(db, underlying: str, option_type: str, trade_date: str, expiry_kind: str) -> str:
    """Sync port of async_entry_engine._async_resolve_expiry_from_tokens."""
    broker_filter = {"broker": _active_feed_broker(db)}
    query: dict[str, Any] = {
        **broker_filter,
        "instrument": underlying,
        "option_type": option_type.upper(),
        "expiry": {"$gte": trade_date},
    }
    raw_expiries = db._db["active_option_tokens"].distinct("expiry", query)
    expiries = sorted({str(e)[:10] for e in raw_expiries if e})
    if not expiries:
        return ""
    if "Monthly" in expiry_kind:
        monthly = [list(group)[-1] for _key, group in groupby(expiries, key=lambda d: d[:7])]
        if not monthly:
            return ""
        return (monthly[1] if len(monthly) > 1 else monthly[0]) if "NextMonthly" in expiry_kind else monthly[0]
    if "NextWeekly" in expiry_kind:
        return expiries[1] if len(expiries) > 1 else expiries[0]
    return expiries[0]


class ResolvedLeg:
    __slots__ = ("expiry", "strike", "option_type", "ltp", "symbol", "token", "quantity", "broker_order_kwargs")

    def __init__(self, expiry: str, strike: float, option_type: str, ltp: float, symbol: str, token: str, quantity: int, broker_order_kwargs: dict):
        self.expiry = expiry
        self.strike = strike
        self.option_type = option_type
        self.ltp = ltp
        self.symbol = symbol
        self.token = token
        self.quantity = quantity
        self.broker_order_kwargs = broker_order_kwargs


def resolve_leg_contract(
    db: MongoData,
    underlying: str,
    leg: dict,
    spot_price: float,
    broker_configuration_id: str,
    trade_date: str,
) -> ResolvedLeg | None:
    """Resolves one saved-strategy leg into a concrete tradeable contract
    right now. Returns None if resolution fails at any step (no expiry in
    active_option_tokens, chain fetch empty, strike not found) — callers
    should treat that as "can't enter this leg yet", not raise, since a
    momentarily-stale instrument master shouldn't crash the whole session."""
    option_type = "CE" if "CE" in str(leg.get("InstrumentKind", "")) else "PE"
    position = "SELL" if "Sell" in str(leg.get("PositionType", "")) else "BUY"
    expiry_kind = str(leg.get("ExpiryKind", "ExpiryType.Weekly"))
    entry_kind = str(leg.get("EntryType", "EntryType.EntryByStrikeType"))
    strike_param = leg.get("StrikeParameter", "StrikeType.ATM")
    lots = int((leg.get("LotConfig") or {}).get("Value", 1))

    expiry = resolve_expiry(db, underlying, option_type, trade_date, expiry_kind)
    if not expiry:
        return None

    chain = fetch_full_chain(db, underlying, expiry, spot_price)
    if not chain or not chain.get(option_type):
        return None

    row = select_strike_live(chain, entry_kind, strike_param, option_type, position, spot_price, underlying)
    if not row:
        return None

    lot_size = db.get_lot_size(trade_date, underlying)
    quantity = max(1, lots) * int(lot_size)

    broker_kwargs = _dhan_broker_kwargs(db, broker_configuration_id, expiry, float(row["strike"]), option_type)

    return ResolvedLeg(
        expiry=expiry,
        strike=float(row["strike"]),
        option_type=option_type,
        ltp=float(row.get("ltp") or 0.0),
        symbol=str(row.get("symbol") or ""),
        token=str(row.get("token") or ""),
        quantity=quantity,
        broker_order_kwargs=broker_kwargs,
    )


def get_live_ltp_for_known_contract(db, underlying: str, expiry: str, strike: float, option_type: str, spot_price: float) -> float | None:
    """Current LTP for a contract whose strike/expiry are already known
    (i.e. one we already entered) — fetches the same chain resolve_leg_contract
    would, but just looks up the matching row instead of running strike
    SELECTION logic again, since there's nothing to select: we need THIS
    contract's price, not "whichever ATM/OTM strike is current now" (which
    may have drifted to a different strike since entry)."""
    chain = fetch_full_chain(db, underlying, expiry, spot_price)
    rows = (chain or {}).get(option_type.upper()) or []
    row = next((r for r in rows if abs(float(r.get("strike") or -1) - strike) < 0.01), None)
    return float(row["ltp"]) if row and row.get("ltp") is not None else None


def _dhan_broker_kwargs(db, broker_configuration_id: str, expiry: str, strike: float, option_type: str) -> dict:
    try:
        if not broker_configuration_id:
            return {}
        from bson import ObjectId

        broker_doc = db._db["broker_configuration"].find_one({"_id": ObjectId(broker_configuration_id)}) or {}
        if not _is_dhan_doc(broker_doc):
            return {}
        underlying_doc = db._db["active_option_tokens"].find_one(
            {
                "broker": "dhan",
                "expiry": str(expiry or "").strip()[:10],
                "strike": float(strike or 0),
                "option_type": str(option_type or "").strip().upper(),
            }
        )
        if not underlying_doc:
            return {}
        security_id = str(underlying_doc.get("token") or underlying_doc.get("tokens") or "").strip()
        if not security_id:
            return {}
        exchange_segment = str(underlying_doc.get("ws_segment") or "").strip().upper() or "NSE_FNO"
        return {"security_id": security_id, "exchange_segment": exchange_segment}
    except Exception:
        return {}
