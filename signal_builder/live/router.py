"""
REST surface for the signal live executor — activate/stop/status/list.
Entirely new endpoints under /signal/live/*, backed by the isolated
signal_live_trades collection (never algo_trades). Reuses the same
_resolve_signal_user_id fallback convention as router.py's saved-strategy
endpoints so behavior stays consistent whether or not auth enforcement is
on.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from bson import ObjectId
from fastapi import APIRouter, Body, Depends, HTTPException

from features import auth as app_auth
from features.mongo_data import MongoData

from ..service import SAVED_STRATEGIES_COLLECTION
from . import executor
from .supervisor import SIGNAL_LIVE_TRADES_COLLECTION

router = APIRouter(prefix="/signal/live", tags=["signal-live"])

_SIGNAL_DEFAULT_USER_ID = "6a3917c7e0e323bfd2a398e7"


def _resolve_signal_user_id(current_user: dict[str, Any]) -> str:
    raw = (current_user or {}).get("_id")
    return str(raw) if raw else _SIGNAL_DEFAULT_USER_ID


def _serialize(doc: dict) -> dict:
    out = dict(doc)
    out["_id"] = str(out["_id"])
    return out


@router.post("/activate")
async def activate_signal_live(
    payload: dict[str, Any] = Body(...),
    current_user: dict = Depends(app_auth.get_current_user),
) -> dict[str, Any]:
    """body: {strategy_id, mode: 'paper'|'live', broker_configuration_id?}
    broker_configuration_id is required when mode == 'live' (which broker
    account to actually place orders through) and ignored for 'paper'."""
    strategy_id = str(payload.get("strategy_id") or "").strip()
    mode = str(payload.get("mode") or "").strip()
    broker_configuration_id = str(payload.get("broker_configuration_id") or "").strip()

    if not strategy_id:
        raise HTTPException(status_code=400, detail="strategy_id is required")
    if mode not in ("paper", "live"):
        raise HTTPException(status_code=400, detail="mode must be 'paper' or 'live'")
    if mode == "live" and not broker_configuration_id:
        raise HTTPException(status_code=400, detail="broker_configuration_id is required for live mode")

    db = MongoData()
    try:
        strategy = db._db[SAVED_STRATEGIES_COLLECTION].find_one({"_id": ObjectId(strategy_id)})
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid strategy_id")
    if not strategy:
        raise HTTPException(status_code=404, detail="Strategy not found")

    cfg = (strategy.get("full_config") or {}).get("strategy") or {}
    underlying = str(cfg.get("Ticker") or strategy.get("underlying") or "").strip().upper()
    if not underlying:
        raise HTTPException(status_code=400, detail="Strategy has no underlying configured")

    indicators = strategy.get("indicators") or []
    entry_conditions = strategy.get("entryConditions") or []
    exit_conditions = strategy.get("exitConditions") or []
    if not entry_conditions or not exit_conditions:
        raise HTTPException(status_code=400, detail="Strategy has no Entry/Exit signal conditions saved")

    user_id = _resolve_signal_user_id(current_user)
    now = executor.ist_now()
    doc = {
        "user_id": user_id,
        "strategy_id": strategy_id,
        "strategy_name": strategy.get("name") or "",
        "mode": mode,
        "status": "running",
        "underlying": underlying,
        "symbol_type": "index",
        "legs": cfg.get("ListOfLegConfigs") or [],
        "indicators": indicators,
        "entry_conditions": entry_conditions,
        "exit_conditions": exit_conditions,
        "exit_cutoff_hhmm": executor.exit_cutoff_hhmm(cfg),
        "display_resolution": "1",
        "broker_configuration_id": broker_configuration_id if mode == "live" else "",
        "in_position": False,
        "current_position": None,
        "trades": [],
        "last_error": None,
        "created_at": now.isoformat(),
        "updated_at": now.isoformat(),
    }
    result = db._db[SIGNAL_LIVE_TRADES_COLLECTION].insert_one(doc)
    doc["_id"] = result.inserted_id
    return _serialize(doc)


@router.post("/stop/{session_id}")
async def stop_signal_live(
    session_id: str,
    current_user: dict = Depends(app_auth.get_current_user),
) -> dict[str, Any]:
    db = MongoData()
    user_id = _resolve_signal_user_id(current_user)
    try:
        object_id = ObjectId(session_id)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid session_id")
    result = db._db[SIGNAL_LIVE_TRADES_COLLECTION].update_one(
        {"_id": object_id, "$or": [{"user_id": user_id}, {"user_id": {"$exists": False}}]},
        {"$set": {"status": "stopped", "updated_at": datetime.now(timezone.utc).isoformat()}},
    )
    if result.matched_count == 0:
        raise HTTPException(status_code=404, detail="Session not found")
    return {"status": "stopped"}


@router.get("/status/{session_id}")
async def signal_live_status(
    session_id: str,
    current_user: dict = Depends(app_auth.get_current_user),
) -> dict[str, Any]:
    db = MongoData()
    try:
        object_id = ObjectId(session_id)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid session_id")
    doc = db._db[SIGNAL_LIVE_TRADES_COLLECTION].find_one({"_id": object_id})
    if not doc:
        raise HTTPException(status_code=404, detail="Session not found")
    return _serialize(doc)


@router.get("/list")
async def list_signal_live(current_user: dict = Depends(app_auth.get_current_user)) -> list[dict[str, Any]]:
    db = MongoData()
    user_id = _resolve_signal_user_id(current_user)
    docs = db._db[SIGNAL_LIVE_TRADES_COLLECTION].find(
        {"$or": [{"user_id": user_id}, {"user_id": {"$exists": False}}]}
    ).sort("created_at", -1)
    return [_serialize(d) for d in docs]
