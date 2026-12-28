"""
Background loop driving every activated signal_live_trades session — the
algo.signals analogue of algo.trade's `_LiveFastMonitorSupervisor`, but
polling its own isolated collection so algo.trade's own supervisor never
sees (and never needs to touch) a signal-driven trade.

Fixed-interval polling (SUPERVISOR_INTERVAL_SECONDS, matching the cadence
already established for algo.trade's own throttled forward-test mode —
`FORWARD_TEST_QUOTE_CYCLE_INTERVAL_SECONDS = 30.0` in
shared/features/live_fast_monitor.py) rather than per-session bar-close
scheduling: every pass just re-fetches each session's required bars fresh
and re-evaluates its condition chains against whatever the latest closed (or
still-forming) bar is. A bar that hasn't closed since the previous pass just
re-evaluates to the same verdict — harmless — so this trades a little
redundant work for not having to juggle N independently-scheduled wake
times across sessions with different resolutions.
"""

from __future__ import annotations

import asyncio
import logging
import traceback
from datetime import datetime, timezone

from features.mongo_data import MongoData

from . import executor

log = logging.getLogger(__name__)

SUPERVISOR_INTERVAL_SECONDS = 30.0
SIGNAL_LIVE_TRADES_COLLECTION = "signal_live_trades"

MARKET_OPEN_HHMM = "09:15"
MARKET_CLOSE_HHMM = "15:30"


def _within_market_hours(now_utc: datetime) -> bool:
    hhmm = executor.ist_hhmm(now_utc)
    return MARKET_OPEN_HHMM <= hhmm <= MARKET_CLOSE_HHMM


def _run_one_session(db: MongoData, col, session: dict) -> None:
    now = executor.ist_now()
    bars_by_resolution = executor.fetch_bars_by_resolution(session)

    if session.get("in_position"):
        trade = executor.try_exit(db, session, bars_by_resolution)
        if trade is not None:
            col.update_one(
                {"_id": session["_id"]},
                {
                    "$push": {"trades": trade},
                    "$set": {"in_position": False, "current_position": None, "updated_at": now.isoformat(), "last_error": None},
                },
            )
            log.info("[SIGNAL LIVE] session=%s exited reason=%s pnl=%s", session["_id"], trade["exit_reason"], trade["total_pnl"])
        else:
            col.update_one({"_id": session["_id"]}, {"$set": {"updated_at": now.isoformat()}})
    else:
        position = executor.try_enter(db, session, bars_by_resolution)
        if position is not None:
            col.update_one(
                {"_id": session["_id"]},
                {"$set": {"in_position": True, "current_position": position, "updated_at": now.isoformat(), "last_error": None}},
            )
            log.info("[SIGNAL LIVE] session=%s entered legs=%s", session["_id"], len(position["legs"]))
        else:
            col.update_one({"_id": session["_id"]}, {"$set": {"updated_at": now.isoformat()}})


async def _run_once() -> None:
    now = executor.ist_now()
    if not _within_market_hours(now):
        return

    db = MongoData()
    col = db._db[SIGNAL_LIVE_TRADES_COLLECTION]
    sessions = list(col.find({"status": "running"}))

    for session in sessions:
        try:
            await asyncio.to_thread(_run_one_session, db, col, session)
        except Exception as exc:  # noqa: BLE001 — one broken session must not stop the others
            log.error("[SIGNAL LIVE] session=%s tick error: %s\n%s", session.get("_id"), exc, traceback.format_exc())
            col.update_one({"_id": session["_id"]}, {"$set": {"last_error": str(exc), "updated_at": now.isoformat()}})


async def start_supervisor_loop() -> None:
    """Started once at signal_main.py startup as a background asyncio task."""
    log.info("[SIGNAL LIVE] supervisor loop starting (interval=%ss)", SUPERVISOR_INTERVAL_SECONDS)
    while True:
        try:
            await _run_once()
        except Exception as exc:  # noqa: BLE001 — the loop itself must never die
            log.error("[SIGNAL LIVE] supervisor pass error: %s\n%s", exc, traceback.format_exc())
        await asyncio.sleep(SUPERVISOR_INTERVAL_SECONDS)
