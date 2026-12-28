"""
Signal Chart's own chart-state + alerts persistence, plus the chart's raw
market-data endpoints (symbol search, historical bars, option expiries/
strikes) — independent of shared/chart_api.py (which backs the Full Chart
page, mounted only on algo.simulator's process). Deliberately a separate
implementation rather than a shared one: the Full Chart page's chart_api.py
enforces Simulator's own plan/subscription limits
(tv_max_indicator_conditions, tv_price_alerts_count,
tv_trendline_alerts_count) before saving an alert — Signal has no
subscription/plan model yet (one is coming later, separately), so none of
those checks apply here, and none of Simulator's own code is touched to
make that true.

Reads/writes the SAME underlying Mongo collections chart_api.py uses
(stock_data.tv_chart_state / stock_data.tv_alerts) rather than a separate
signal-only collection — those are already scoped by (user_id, page_id,
symbol), and the Signal Chart page already sends its own distinct
page_id="simulator_signal_chart_workspace" (see Simulator/signal/Chart.tsx),
so there's no collision risk with the Full Chart page's own alerts. Using
the same collection also means the already-running alert_checker monitor
loop (started inside algo.simulator's process, watching this same
collection) keeps firing Signal's price/trendline/indicator alerts exactly
like it already does for the Full Chart page — reimplementing that
background monitor here too would double-fire every alert.

The market-data endpoints (symbol_search, symbol_historical_chart,
option_expiries, option_strikes) call straight into features.chart_data —
the same functions chart_api.py's own versions of these four routes call.
That module already lives in shared/features/ (symlinked into every algo.*
service, this one included), so exposing them here isn't a duplication at
all, just a second, independent set of route handlers over already-shared
logic — needed so the Signal Chart page's candles/symbol-search/option-chain
picker work without algo.simulator running at all.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from pymongo import MongoClient

from features import auth as app_auth
from features.chart_data import (
    get_option_expiries,
    get_option_strikes,
    get_symbol_historical_chart_bars,
    search_symbol_universe,
)
from features.mongo_data import MONGO_URI

router = APIRouter(prefix="/signal", tags=["signal-chart-sync"])

_mongo_client = MongoClient(MONGO_URI)
_stock_db = _mongo_client["stock_data"]
_tv_chart_state_col = _stock_db["tv_chart_state"]
_tv_alerts_col = _stock_db["tv_alerts"]
_tv_tool_condition_col = _stock_db["signal_tv_tool_condition"]

IST = timezone(timedelta(hours=5, minutes=30))

# Crossing-style conditions offered for every plain line/angle drawing tool —
# matches Chart.tsx's own DEFAULT_CONDITION_OPTIONS fallback exactly (that
# fallback is meant to look identical to what a real single_line tool
# returns here, per its own comment), and CONDITION_KEY_TO_DIRECTION's key
# names (cross/cross_up/cross_down/greater/less).
_SINGLE_LINE_CONDITIONS = [
    {"key": "cross", "label": "Crossing"},
    {"key": "cross_up", "label": "Crossing Up"},
    {"key": "cross_down", "label": "Crossing Down"},
    {"key": "greater", "label": "Greater Than"},
    {"key": "less", "label": "Less Than"},
]
# Channel-style conditions — only LineToolParallelChannel uses these
# (Chart.tsx's own tool_group split is exactly single_line vs. this one
# channel tool; see its case "parallel_channel" branch).
_CHANNEL_CONDITIONS = [
    {"key": "enter_channel", "label": "Enter Channel"},
    {"key": "exit_channel", "label": "Exit Channel"},
    {"key": "inside_channel", "label": "Inside Channel"},
    {"key": "outside_channel", "label": "Outside Channel"},
]

# One row per TradingView drawing tool this chart's alert flow supports —
# tool_key values and their real TV meaning come straight from Chart.tsx's
# own SHAPE_TYPE_TO_TOOL_KEY map (the frontend already translates each
# drawn shape's type into these exact LineTool* names before looking a row
# up here by tool_key).
_DEFAULT_TOOL_CONDITIONS: list[dict[str, Any]] = [
    {"tool_key": "LineToolTrendLine", "tool_name": "Trend Line", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolRay", "tool_name": "Ray", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolInfoLine", "tool_name": "Info Line", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolExtended", "tool_name": "Extended Line", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolTrendAngle", "tool_name": "Trend Angle", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolHorzLine", "tool_name": "Horizontal Line", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolHorzRay", "tool_name": "Horizontal Ray", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolVertLine", "tool_name": "Vertical Line", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolDisjointAngle", "tool_name": "Disjoint Angle", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolFlatBottom", "tool_name": "Flat Top/Bottom", "tool_group": "single_line", "conditions": _SINGLE_LINE_CONDITIONS},
    {"tool_key": "LineToolParallelChannel", "tool_name": "Parallel Channel", "tool_group": "channel", "conditions": _CHANNEL_CONDITIONS},
]


class ChartStateIn(BaseModel):
    page_id: str = "simulator_signal_chart_workspace"
    symbol: str = "nifty_50"
    layout: Any = None
    resolution: str | None = None


class ChartAlertIn(BaseModel):
    page_id: str = "simulator_signal_chart_workspace"
    symbol: str = "nifty_50"
    alert: dict[str, Any]


def _get_required_user_id(current_user: dict) -> str:
    user_id = str(current_user.get("_id") or "").strip()
    if not user_id:
        raise HTTPException(status_code=401, detail="Authenticated user is required")
    return user_id


@router.get("/chart-state")
async def get_signal_chart_state(
    page_id: str = Query(default="simulator_signal_chart_workspace"),
    symbol: str = Query(default="nifty_50"),
    current_user: dict = Depends(app_auth.require_current_user),
) -> dict:
    try:
        user_id = _get_required_user_id(current_user)
        doc = _tv_chart_state_col.find_one(
            {"user_id": user_id, "page_id": page_id, "symbol": symbol},
            {"_id": 0, "layout": 1, "resolution": 1, "updated_at": 1, "page_id": 1, "symbol": 1},
        )
        return {
            "status": "success",
            "state": doc
            or {
                "page_id": page_id,
                "symbol": symbol,
                "layout": None,
                "resolution": None,
                "updated_at": None,
            },
        }
    except HTTPException:
        raise
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.put("/chart-state")
async def save_signal_chart_state(
    body: ChartStateIn,
    current_user: dict = Depends(app_auth.require_current_user),
) -> dict:
    try:
        user_id = _get_required_user_id(current_user)
        normalized_page_id = str(body.page_id or "simulator_signal_chart_workspace").strip() or "simulator_signal_chart_workspace"
        normalized_symbol = str(body.symbol or "nifty_50").strip() or "nifty_50"
        now_str = datetime.now(IST).strftime("%Y-%m-%dT%H:%M:%S")
        _tv_chart_state_col.update_one(
            {"user_id": user_id, "page_id": normalized_page_id, "symbol": normalized_symbol},
            {
                "$set": {
                    "user_id": user_id,
                    "page_id": normalized_page_id,
                    "symbol": normalized_symbol,
                    "layout": body.layout,
                    "resolution": body.resolution,
                    "updated_at": now_str,
                }
            },
            upsert=True,
        )
        return {"status": "success", "updated_at": now_str}
    except HTTPException:
        raise
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.get("/alerts")
async def list_signal_chart_alerts(
    page_id: str = Query(default="simulator_signal_chart_workspace"),
    symbol: str = Query(default="nifty_50"),
    current_user: dict = Depends(app_auth.require_current_user),
) -> dict:
    try:
        user_id = _get_required_user_id(current_user)
        docs = list(_tv_alerts_col.find({"user_id": user_id, "page_id": page_id, "symbol": symbol}, {"_id": 0}))
        for doc in docs:
            owner_id = doc.get("webhook_owner_id")
            if isinstance(owner_id, ObjectId):
                doc["webhook_owner_id"] = str(owner_id)
        return {"status": "success", "alerts": docs}
    except HTTPException:
        raise
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.put("/alerts/{alert_id}")
async def save_signal_chart_alert(
    alert_id: str,
    body: ChartAlertIn,
    current_user: dict = Depends(app_auth.require_current_user),
) -> dict:
    """Upserts exactly one alert document, scoped to this user — no
    plan/subscription checks (see module docstring)."""
    try:
        user_id = _get_required_user_id(current_user)
        normalized_page_id = str(body.page_id or "simulator_signal_chart_workspace").strip() or "simulator_signal_chart_workspace"
        normalized_symbol = str(body.symbol or "nifty_50").strip() or "nifty_50"
        now_str = datetime.now(IST).strftime("%Y-%m-%dT%H:%M:%S")
        doc = dict(body.alert)
        doc["id"] = alert_id
        doc["user_id"] = user_id
        doc["page_id"] = normalized_page_id
        doc["symbol"] = normalized_symbol
        doc["updated_at"] = now_str
        _tv_alerts_col.update_one(
            {"id": alert_id, "user_id": user_id},
            {"$set": doc},
            upsert=True,
        )
        return {"status": "success", "updated_at": now_str}
    except HTTPException:
        raise
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.delete("/alerts/{alert_id}")
async def delete_signal_chart_alert(
    alert_id: str,
    current_user: dict = Depends(app_auth.require_current_user),
) -> dict:
    try:
        user_id = _get_required_user_id(current_user)
        _tv_alerts_col.delete_one({"id": alert_id, "user_id": user_id})
        return {"status": "success"}
    except HTTPException:
        raise
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.get("/symbol_search")
async def signal_chart_symbol_search(
    q: str = Query(default=""),
    limit: int = Query(default=30, ge=1, le=100),
) -> dict[str, Any]:
    try:
        # Blocking pymongo work (incl. an unanchored regex scan) — off this
        # process's event loop, same reason chart_api.py's own version does.
        items = await asyncio.to_thread(search_symbol_universe, q, limit=limit)
        return {"status": "success", "items": items}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/symbol_historical_chart")
async def signal_chart_symbol_historical_chart(
    symbol: str = Query(..., description="Ticker from /signal/symbol_search, e.g. nifty_50, RELIANCE, GOLD, NIFTY (future/option)"),
    symbol_type: str = Query(default="index", description="index | stock | commodity | future | option"),
    from_ts: int | None = Query(default=None, alias="from"),
    to_ts: int | None = Query(default=None, alias="to"),
    resolution: str = Query(default="1D", description="5/15/30/60/240/480 (minutes) or 1D"),
    expiry: str | None = Query(default=None, description="Required when symbol_type=option, e.g. 2026-08-28"),
    strike: float | None = Query(default=None, description="Required when symbol_type=option"),
    option_type: str | None = Query(default=None, description="Required when symbol_type=option: CE | PE"),
) -> dict[str, Any]:
    try:
        return get_symbol_historical_chart_bars(
            symbol, symbol_type, from_ts=from_ts, to_ts=to_ts, resolution=resolution,
            expiry=expiry, strike=strike, option_type=option_type,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/option_expiries")
async def signal_chart_option_expiries(
    instrument: str = Query(..., description="e.g. NIFTY, BANKNIFTY, RELIANCE"),
) -> dict[str, Any]:
    """Step 1 of the chart's option picker — not-yet-expired expiry dates for
    `instrument`'s option chain."""
    try:
        return {"status": "success", "expiries": get_option_expiries(instrument)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/option_strikes")
async def signal_chart_option_strikes(
    instrument: str = Query(..., description="e.g. NIFTY, BANKNIFTY, RELIANCE"),
    expiry: str = Query(..., description="One of the values from /signal/option_expiries, e.g. 2026-08-28"),
) -> dict[str, Any]:
    """Step 2 of the chart's option picker — strikes available at `expiry`,
    with which side (CE/PE) each has a live contract for."""
    try:
        return {"status": "success", "strikes": get_option_strikes(instrument, expiry)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/tv-tool-conditions")
async def signal_tv_tool_conditions() -> list[dict[str, Any]]:
    """Per-drawing-tool Condition options for the alert flow (see Chart.tsx's
    fetchTvToolConditions/SHAPE_TYPE_TO_TOOL_KEY) — auto-seeds
    signal_tv_tool_condition from _DEFAULT_TOOL_CONDITIONS on first call if
    empty, same fallback-to-built-in convention indicator_catalog.py's
    get_indicator_schemas already uses for its own collection."""
    try:
        docs = list(_tv_tool_condition_col.find({}, {"_id": 0}))
        if docs:
            return docs
        for row in _DEFAULT_TOOL_CONDITIONS:
            _tv_tool_condition_col.update_one(
                {"tool_key": row["tool_key"]},
                {"$set": row},
                upsert=True,
            )
        return _DEFAULT_TOOL_CONDITIONS
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
