"""
algo-2_0 signals service (port 8014) — drop-in replacement for
algo.signals (8005) plus the Delta crypto candle store.

Every existing /signal/* and /v1/* route the Signal Chart and other signal
pages call (alerts, chart-state, strategies, symbol_search,
symbol_historical_chart, ...) is served by importing the old
algo.signals/signal_main.py app as-is (same code, same startup loops, no
copy). On top of it:

  GET  /signal/crypto/historical_chart?symbol=BTCUSD&resolution=5&from=&to=
  POST /signal/crypto/backfill   {"symbol": "BTCUSD", "days": 365}
  GET  /signal/crypto/status

Run ONLY ONE of 8005 / 8014 — both own the same background loops (alert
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
_LEGACY_DIR = _HERE.parent.parent / "algo.signals"

# Must load before anything imports features.auth (JWT_SECRET_KEY is read at
# its import time). The legacy dir has no .env of its own, so its own
# load_dotenv finds nothing — load the shared one here.
load_dotenv(_HERE.parent.parent / "shared" / ".env")

# Appended (not prepended) so this dir's own crypto_candles/features win;
# the legacy dir only supplies signal_builder, chart_api, common, algoreq.
sys.path.append(str(_LEGACY_DIR))
_spec = importlib.util.spec_from_file_location("legacy_signal_main", _LEGACY_DIR / "signal_main.py")
_legacy = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_legacy)  # also loads shared/.env via its own load_dotenv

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
