"""
Signals-only entrypoint for the split backend.

Hosts the entire /signal/* domain — indicator catalog, order-config schema,
candlestick/price-action merges, equity trading, stock option/future
historical data, saved strategies (signal_builder/router.py), and the
Signal Chart page's own chart-state/alerts persistence
(signal_builder/chart_sync.py) — as its own independent service, decoupled
from algo.scanner and algo.simulator.

Also hosts the main TradingView chart domain (chart-state/alerts/
alert-checker/indicator-alert-monitor/symbol_search/symbol_historical_chart,
under /v1 — see chart_api.py) and owns the price/trendline + indicator
alert-checker background loop (start_chart_background_loops). This used to
be mounted on algo.scanner (loop owner) and duplicated REST-only on
algo.simulator; now lives here as the single home for both the REST surface
and the loop, so algo.scanner/algo.simulator no longer need to run it at
all. chart_api.py is symlinked in from ../shared/chart_api.py like every
other service's copy — its data layer (features/chart_data.py) has no
dependency on the scanner-only `scanner` package, which is what made this
move possible.
Previously mounted inside algo.scanner (see that service's scanner_main.py,
which has had its own signal_builder import/mount removed) purely because
algo.trade explicitly strips signal_builder from its own copy of api.py and
signal_builder had to live *somewhere* runnable; now split out entirely so
the signals domain can be run/restarted/scaled on its own, with no relation
to algo.simulator or any other domain's process.

Shared dependency code lives in ../shared and is symlinked into this folder
rather than duplicated, same convention every other algo.* service here
follows — this is legitimate cross-service sharing (every algo.* process
needs the same code, single source of truth), not a dependency on any
specific domain:
  - features/, zerodha_config.json — every algo.* service symlinks these.
  - common/ (common/historical_data.py) — used to be algo.scanner's own
    directory, symlinked from there; moved to ../shared/common so both
    algo.scanner and this service symlink the same single copy instead of
    one depending on the other's checkout.

Everything else that used to reach into algo.scanner specifically (not
genuinely shared code, just code that happened to live there) is now a
local, independent copy instead of a symlink or cross-process import, so
this service has zero remaining dependency on algo.scanner's or
algo.simulator's own api.py/service code:
  - algoreq/indicators.json here is this service's own copy (was
    algo.scanner/scanner/algoreq/indicators.json — indicator_catalog.py's
    ROOT_DIR now points locally).
  - signal_builder/equity_trading.py's Dhan quote helpers
    (_get_dhan_equity_sec_id, _fetch_dhan_market_data, _load_latest_closes)
    are local reimplementations of what used to be lazy cross-process
    imports from algo.scanner's api.py/scanner/service.py — kept deliberately
    minimal (e.g. only the equity id map, not the full options-chain master
    algo.scanner's version also builds) since that's all get_equity_quotes
    ever needed.
These two can drift from algo.scanner's own copy if one side changes
without the other — an accepted tradeoff for staying independent rather
than secretly still coupled to algo.scanner's process/repo.

Run (from /media/ashok-innoppl/7CD60970D6092C48/algo-backend/algo.signals):
    uvicorn signal_main:app --reload --port 8005
"""

import pathlib

from dotenv import load_dotenv

# Must run before anything below imports features.auth — JWT_SECRET_KEY is
# read via os.getenv() at THAT module's import time, so loading .env any
# later leaves it permanently empty for this whole process (every real JWT
# then fails signature verification with a generic 401 "Invalid
# authentication token", regardless of how valid the token actually is).
# Same load_dotenv(path-to-own-.env) call every other algo.* service's own
# api.py already makes — this .env is symlinked in from ../shared/.env like
# every other service's copy.
load_dotenv(pathlib.Path(__file__).resolve().parent / ".env")

import asyncio  # noqa: E402

from fastapi import FastAPI  # noqa: E402
from fastapi.middleware.cors import CORSMiddleware  # noqa: E402

from signal_builder import router as signal_router  # noqa: E402
from signal_builder.chart_sync import router as signal_chart_sync_router  # noqa: E402
from signal_builder.live.router import router as signal_live_router  # noqa: E402
from signal_builder.live.supervisor import start_supervisor_loop  # noqa: E402

app = FastAPI(title="Signals Service")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(signal_router)
app.include_router(signal_chart_sync_router)
app.include_router(signal_live_router)


@app.on_event("startup")
async def _start_signal_live_supervisor() -> None:
    # Background loop for every activated signal_live_trades session (see
    # signal_builder/live/supervisor.py) — fully separate from algo.trade's
    # own _LiveFastMonitorSupervisor/algo_trades collection, started here
    # since this is the one process that owns the signal-driven live/paper
    # trading feature end to end.
    asyncio.create_task(start_supervisor_loop())


# ── Chart domain (TradingView chart-state/alerts/alert-checker/
# indicator-alert-monitor/symbol_search/symbol_historical_chart) ────────────
# chart_api.py is symlinked in from ../shared/chart_api.py, same convention
# as every other symlinked dependency above. This process is now the single
# owner of both the REST surface and the background alert-checker loop —
# algo.scanner and algo.simulator used to split this (scanner ran the loop,
# both scanner and simulator mounted the REST router) purely because chart
# alerts predate this service; consolidating here removes that split.
from chart_api import router as chart_router, start_chart_background_loops  # noqa: E402
from features.alert_checker import (  # noqa: E402
    start_alert_checker_monitor,
    stop_alert_checker_monitor,
    is_alert_checker_running,
    start_indicator_alert_monitor,
    stop_indicator_alert_monitor,
    is_indicator_alert_monitor_running,
)
from features.market_hours_scheduler import run_market_hours_scheduler  # noqa: E402

app.include_router(chart_router)


@app.on_event("startup")
async def _start_chart_alerts() -> None:
    # Starts the always-on price/trendline alert loop (2s Mongo poll). The
    # heavier indicator-condition loop stays manual — started/stopped via
    # /v1/indicator-alert-monitor/{start,stop}, same on-demand pattern the
    # Simulator Monitor and this service's own live-trades supervisor use.
    asyncio.create_task(start_chart_background_loops())


@app.on_event("startup")
async def _chart_alerts_market_hours_schedule() -> None:
    """
    Auto-stop the TradingView Alert Checker and Indicator Alert Monitor
    after market close, auto-start both again ~09:10 next weekday — see
    features/market_hours_scheduler.py. /v1/alert-checker/{start,stop} and
    /v1/indicator-alert-monitor/{start,stop} remain available as a manual
    override at any time.
    """
    asyncio.create_task(run_market_hours_scheduler(
        name="tv-alert-checker",
        start_fn=start_alert_checker_monitor,
        stop_fn=stop_alert_checker_monitor,
        is_running_fn=is_alert_checker_running,
    ))
    asyncio.create_task(run_market_hours_scheduler(
        name="indicator-alert-monitor",
        start_fn=start_indicator_alert_monitor,
        stop_fn=stop_indicator_alert_monitor,
        is_running_fn=is_indicator_alert_monitor_running,
    ))


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "service": "signals"}
