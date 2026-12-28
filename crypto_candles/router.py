from __future__ import annotations

import asyncio
from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from .service import get_chart_bars, get_status, start_backfill

router = APIRouter(prefix="/signal/crypto", tags=["signal-crypto"])


class BackfillIn(BaseModel):
    symbol: str = "BTCUSD"
    days: int = 30


@router.get("/historical_chart")
async def crypto_historical_chart(
    symbol: str = Query(default="BTCUSD", description="Delta symbol, e.g. BTCUSD, ETHUSD"),
    resolution: str = Query(default="5", description="1/3/5/15/30/60/120/240 (minutes) or 1D"),
    from_ts: int = Query(..., alias="from", description="unix seconds"),
    to_ts: Optional[int] = Query(default=None, alias="to", description="unix seconds, default now"),
) -> dict[str, Any]:
    """Stored Delta candles for the Signal chart — indicators/backtest run on the chart side."""
    try:
        return await asyncio.to_thread(get_chart_bars, symbol, resolution, from_ts, to_ts)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/backfill")
async def crypto_backfill(body: BackfillIn) -> dict[str, Any]:
    """Load past 1m candles from Delta into Mongo (background; poll /status). Max 730 days."""
    return start_backfill(body.symbol, body.days)


@router.get("/status")
async def crypto_status() -> dict[str, Any]:
    return await asyncio.to_thread(get_status)
