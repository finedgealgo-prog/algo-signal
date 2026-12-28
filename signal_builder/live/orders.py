"""
Order execution for the signal live executor — paper mode simulates a fill
at the resolved contract's current LTP with zero broker interaction; live
mode places a real order through the exact same broker-agnostic primitive
algo.trade's own live engine uses.

get_broker_for_trade (reused as-is, read-only) only ever reads
trade['broker'] from whatever dict it's given — passing a synthetic
{'broker': broker_configuration_id} works identically to a real algo_trades
trade doc, with zero coupling to that collection.
"""

from __future__ import annotations

from datetime import datetime, timezone

from features.live_order_manager import get_broker_for_trade
from features.order_execution import place_broker_order

from .contracts import ResolvedLeg

OPTIONS_EXCHANGE = "NFO"
PRODUCT_INTRADAY = "MIS"


def resolve_broker(db, broker_configuration_id: str):
    """None for paper mode (broker_configuration_id empty) or if resolution
    fails — callers must treat a live-mode None as a hard stop, not a silent
    skip (see executor.py)."""
    if not broker_configuration_id:
        return None
    return get_broker_for_trade(db, {"broker": broker_configuration_id})


def execute_leg_order(
    mode: str,
    db,
    broker_configuration_id: str,
    leg: ResolvedLeg,
    transaction_type: str,
    context: dict,
) -> dict:
    """Returns {"order_id","status","message","fill_price"}. Paper mode
    never calls the broker — the "fill" is just the resolved contract's
    current chain LTP, same price a real MARKET order would have executed
    near. Live mode calls the real place_broker_order primitive (no
    algo_trades/broker_orders side effects — see module docstring)."""
    if mode == "paper":
        return {
            "order_id": f"paper-{datetime.now(timezone.utc).timestamp()}",
            "status": "success",
            "message": "Simulated fill (paper mode)",
            "fill_price": leg.ltp,
        }

    broker = resolve_broker(db, broker_configuration_id)
    if broker is None:
        return {"order_id": "", "status": "error", "message": "No broker session available", "fill_price": 0.0}

    result = place_broker_order(
        broker,
        tradingsymbol=leg.symbol,
        exchange=OPTIONS_EXCHANGE,
        transaction_type=transaction_type,
        quantity=leg.quantity,
        order_type="MARKET",
        product=PRODUCT_INTRADAY,
        variety="regular",
        context=context,
        broker_kwargs=leg.broker_order_kwargs or None,
    )
    result["fill_price"] = leg.ltp
    return result
