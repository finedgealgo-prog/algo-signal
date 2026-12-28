"""
Per-session evaluation + state transitions for one activated signal live
session — the algo.signals equivalent of "one tick of algo.trade's
_LiveFastMonitorSupervisor," but reading a signal_live_trades doc instead of
algo_trades, and triggered by the Signal Chart's own Entry/Exit condition
chains instead of a fixed EntryIndicators/ExitIndicators time.

Same Intraday semantics already implemented for the backtest path
(StrategyConfigModal.tsx's buildSignalTradeWindows / algo.trade's
SignalTradeWindows): exit = the Exit condition chain firing, OR the
strategy's own configured same-day exit time being reached — whichever
happens first. Live can't peek at the future the way backtest's post-hoc
pairing can (see the conversation's explicit race-condition discussion), so
this checks both every wake and acts on whichever is true first, which is
the correct live equivalent.

v1 scope, deliberately: no per-leg SL/target/trailing/lazy-leg monitoring
(backtest already has all of that; live entry/exit here is purely
signal-condition + same-day-cutoff driven, matching exactly what was asked
for). No re-entry. No BTST/Positional carry-forward (still Intraday-only,
per "ipothaiuku intraday strategy ah paniko").
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from . import bars as live_bars
from . import condition_engine as ce
from .contracts import ResolvedLeg, get_live_ltp_for_known_contract, resolve_leg_contract
from .orders import execute_leg_order

IST_OFFSET_MINUTES = 5 * 60 + 30


def ist_now() -> datetime:
    return datetime.now(timezone.utc)


def _find_time_indicator(indicator_group: dict | None) -> tuple[int, int] | None:
    """Python port of algo-admin's findTimeIndicator (Strategy.tsx)."""
    if not indicator_group or not isinstance(indicator_group.get("Value"), list):
        return None
    for node in indicator_group["Value"]:
        if (
            node.get("Type") == "IndicatorTreeNodeType.DataNode"
            and (node.get("Value") or {}).get("IndicatorName") == "IndicatorType.TimeIndicator"
        ):
            params = (node.get("Value") or {}).get("Parameters") or {}
            try:
                return int(params.get("Hour", 15)), int(params.get("Minute", 15))
            except (TypeError, ValueError):
                return None
    return None


def exit_cutoff_hhmm(strategy_config: dict) -> str:
    parsed = _find_time_indicator(strategy_config.get("ExitIndicators"))
    if parsed:
        hour, minute = parsed
        return f"{hour:02d}:{minute:02d}"
    return "15:15"


def ist_hhmm(now_utc: datetime) -> str:
    total_minutes = (now_utc.hour * 60 + now_utc.minute + IST_OFFSET_MINUTES) % (24 * 60)
    return f"{total_minutes // 60:02d}:{total_minutes % 60:02d}"


def ist_date_str(now_utc: datetime) -> str:
    ist = now_utc + timedelta(minutes=IST_OFFSET_MINUTES)
    return ist.strftime("%Y-%m-%d")


def fetch_bars_by_resolution(session: dict) -> dict[str, list[dict]]:
    resolutions = ce.required_resolutions(session.get("indicators") or [], session["display_resolution"])
    underlying = session["underlying"]
    symbol_type = session.get("symbol_type", "index")
    return {res: live_bars.fetch_recent_bars(underlying, symbol_type, res) for res in resolutions}


def _spot_price(bars_by_resolution: dict[str, list[dict]], display_resolution: str) -> float | None:
    display_bars = bars_by_resolution.get(display_resolution) or []
    if not display_bars:
        return None
    return float(display_bars[-1]["close"])


def try_enter(db, session: dict, bars_by_resolution: dict[str, list[dict]]) -> dict | None:
    """Returns a new `current_position` dict if the entry chain just fired
    and every leg resolved + executed, else None (no entry this wake)."""
    display_bars = bars_by_resolution.get(session["display_resolution"]) or []
    if not display_bars:
        return None

    fired = ce.evaluate_condition_rows_last_bar(
        session.get("entry_conditions") or [],
        session.get("indicators") or [],
        display_bars,
        session["display_resolution"],
        bars_by_resolution,
    )
    if not fired:
        return None

    spot = _spot_price(bars_by_resolution, session["display_resolution"])
    if spot is None:
        return None

    now = ist_now()
    trade_date = ist_date_str(now)
    mode = session["mode"]
    broker_configuration_id = session.get("broker_configuration_id") or ""

    legs_out = []
    for i, leg_cfg in enumerate(session.get("legs") or []):
        resolved = resolve_leg_contract(db, session["underlying"], leg_cfg, spot, broker_configuration_id, trade_date)
        if resolved is None:
            # One unresolvable leg voids the whole entry — a partial basket
            # (some legs on, some not) is worse than skipping this wake and
            # trying again on the next bar-close.
            return None
        transaction_type = "SELL" if "Sell" in str(leg_cfg.get("PositionType", "")) else "BUY"
        result = execute_leg_order(
            mode, db, broker_configuration_id, resolved, transaction_type,
            context={"source": "signal_live", "strategy_id": session.get("strategy_id"), "leg_index": i},
        )
        legs_out.append({
            "leg_index": i,
            "position": transaction_type,
            "option_type": resolved.option_type,
            "expiry": resolved.expiry,
            "strike": resolved.strike,
            "symbol": resolved.symbol,
            "token": resolved.token,
            "quantity": resolved.quantity,
            "broker_order_kwargs": resolved.broker_order_kwargs,
            "entry_price": result.get("fill_price", resolved.ltp),
            "entry_order_id": result.get("order_id", ""),
            "entry_order_status": result.get("status", "error"),
        })

    return {
        "entry_time": now.isoformat(),
        "entry_date": trade_date,
        "spot_at_entry": spot,
        "legs": legs_out,
    }


def _leg_pnl(leg: dict, exit_price: float) -> float:
    """SELL leg profits as price falls, BUY leg profits as price rises."""
    if leg["position"] == "SELL":
        return round((leg["entry_price"] - exit_price) * leg["quantity"], 2)
    return round((exit_price - leg["entry_price"]) * leg["quantity"], 2)


def try_exit(db, session: dict, bars_by_resolution: dict[str, list[dict]]) -> dict | None:
    """Returns a completed trade record if either the Exit condition chain
    fired, or the strategy's own same-day cutoff time has been reached —
    whichever happens first (see module docstring). None means stay in
    position."""
    display_bars = bars_by_resolution.get(session["display_resolution"]) or []
    if not display_bars:
        return None

    now = ist_now()
    cutoff_hit = ist_hhmm(now) >= session["exit_cutoff_hhmm"]

    signal_exit = ce.evaluate_condition_rows_last_bar(
        session.get("exit_conditions") or [],
        session.get("indicators") or [],
        display_bars,
        session["display_resolution"],
        bars_by_resolution,
    )

    if not (signal_exit or cutoff_hit):
        return None

    exit_reason = "signal_exit" if signal_exit else "same_day_cutoff"
    spot = _spot_price(bars_by_resolution, session["display_resolution"]) or 0.0
    mode = session["mode"]
    broker_configuration_id = session.get("broker_configuration_id") or ""
    position = session["current_position"]

    closed_legs = []
    total_pnl = 0.0
    for leg in position["legs"]:
        # The contract (expiry/strike/symbol/token/quantity) is already
        # known from entry — exit needs a fresh LTP for THIS contract, not
        # a new strike selection (the current ATM strike may have drifted
        # since entry; we're closing what we actually hold, not "whatever
        # ATM is now").
        exit_ltp = get_live_ltp_for_known_contract(
            db, session["underlying"], leg["expiry"], leg["strike"], leg["option_type"], spot,
        )
        exit_ltp = exit_ltp if exit_ltp is not None else leg["entry_price"]
        exit_transaction_type = "BUY" if leg["position"] == "SELL" else "SELL"
        exit_context = {"source": "signal_live", "strategy_id": session.get("strategy_id"), "leg_index": leg["leg_index"]}
        resolved = ResolvedLeg(
            expiry=leg["expiry"], strike=leg["strike"], option_type=leg["option_type"],
            ltp=exit_ltp, symbol=leg["symbol"], token=leg.get("token", ""),
            quantity=leg["quantity"], broker_order_kwargs=leg.get("broker_order_kwargs") or {},
        )
        result = execute_leg_order(mode, db, broker_configuration_id, resolved, exit_transaction_type, exit_context)
        exit_price = result.get("fill_price", exit_ltp)
        pnl = _leg_pnl(leg, exit_price)
        total_pnl += pnl
        closed_legs.append({**leg, "exit_price": exit_price, "exit_order_id": result.get("order_id", ""), "pnl": pnl})

    return {
        "entry_time": position["entry_time"],
        "entry_date": position["entry_date"],
        "exit_time": now.isoformat(),
        "exit_reason": exit_reason,
        "legs": closed_legs,
        "total_pnl": round(total_pnl, 2),
    }
