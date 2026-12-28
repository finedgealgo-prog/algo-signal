"""
algo-2_0 signals service (port 8014) — drop-in replacement for
algo.signals (8005) plus the Delta crypto candle store.

Every /signal/* and /v1/* route the Signal Chart and other signal pages call
(alerts, chart-state, strategies, symbol_search, symbol_historical_chart, ...)
is served by legacy_signal_main.py in this folder (self-contained: signal_builder,
chart_api, algoreq, common live here). On top of it:

  GET  /signal/crypto/historical_chart?symbol=BTCUSD&resolution=5&from=&to=
  POST /signal/crypto/backfill   {"symbol": "BTCUSD", "days": 365}
  GET  /signal/crypto/status

Run ONLY ONE signals service — both would own the same background loops (alert
checker, live-trade supervisor), running both would double them.

Run (from algo-2_0/algo.signals/):
    uvicorn signal_main:app --port 8014
"""

import importlib.util
import os
import pathlib
import sys
import threading

from dotenv import load_dotenv

_HERE = pathlib.Path(__file__).resolve().parent

# Must load before anything imports features.auth (JWT_SECRET_KEY is read at
# its import time): the shared .env lives next to this folder (../shared/.env).
load_dotenv(_HERE.parent / "shared" / ".env")

# The signals app (signal_builder, chart_api, alert checker, live supervisor...) is
# legacy_signal_main.py in THIS folder; the crypto candle store is added on top.
import legacy_signal_main as _legacy  # noqa: E402

from crypto_candles.router import router as crypto_candles_router  # noqa: E402
from crypto_candles.service import live_sync_loop  # noqa: E402

app = _legacy.app
app.title = "Signals Service 2.0"
app.include_router(crypto_candles_router)

_stop = threading.Event()


@app.on_event("startup")
async def _start_crypto_live_sync() -> None:
    # One daemon thread: 1 Delta call per symbol per minute (closed 1m bars).
    if os.getenv("SIGNALS_CRYPTO_LIVE_SYNC", "true").strip().lower() in ("1", "true", "yes", "on"):
        threading.Thread(target=live_sync_loop, args=(_stop,), daemon=True, name="crypto-1m-sync").start()


@app.on_event("shutdown")
async def _stop_crypto_live_sync() -> None:
    _stop.set()
