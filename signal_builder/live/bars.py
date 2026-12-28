"""
Live bar fetching + bar-close scheduling for the signal live executor.

Reuses shared/features/chart_data.py's get_symbol_historical_chart_bars (the
same generalized fetcher algo.signals/signal_builder/chart_sync.py already
uses for the chart's own historical data — broker-agnostic, works for index/
stock/commodity/option) and indicator_alerts.py's bar-close-boundary math
(seconds_until_next_bar_close/get_indicator_lookback_seconds) — the same
scheduling primitives alert_checker.py's own bar-close-scheduled loop uses,
so this wakes on the same cadence a technical-indicator alert would.
"""

from __future__ import annotations

import time

from features.chart_data import SCANNER_INDEX_ALIASES, get_symbol_historical_chart_bars
from features.indicator_alerts import get_indicator_lookback_seconds, seconds_until_next_bar_close

Bar = dict


def _bars_symbol(underlying: str, symbol_type: str) -> str:
    """get_symbol_historical_chart_bars' symbol_type='index' path expects
    the normalized alias form (e.g. 'nifty_50'), a different identifier
    system from the plain ticker ('NIFTY') that active_option_tokens/
    fetch_full_chain/get_lot_size use everywhere else in this package —
    see SCANNER_INDEX_ALIASES' own (broker_symbol, normalized_symbol)
    tuples. Only the bars/indicator path needs this translation."""
    if symbol_type != "index":
        return underlying
    alias = SCANNER_INDEX_ALIASES.get(underlying.upper())
    return alias[1] if alias else underlying


def fetch_recent_bars(
    underlying: str,
    symbol_type: str,
    resolution: str,
    *,
    expiry: str | None = None,
    strike: float | None = None,
    option_type: str | None = None,
) -> list[Bar]:
    """Last ~150 closed bars for (underlying, resolution) — enough lookback
    for any of the Signal builder's indicators (SMA/EMA/RSI/Supertrend all
    default to short periods; get_indicator_lookback_seconds already pads
    for this same "150 bars" target used by the Alerts feature)."""
    now = time.time()
    lookback = get_indicator_lookback_seconds(resolution)
    result = get_symbol_historical_chart_bars(
        _bars_symbol(underlying, symbol_type),
        symbol_type,
        from_ts=int(now - lookback),
        to_ts=int(now),
        resolution=resolution,
        expiry=expiry,
        strike=strike,
        option_type=option_type,
    )
    bars = result.get("bars") or []
    return sorted(bars, key=lambda b: b["time"])


def seconds_until_next_wake(resolutions: set[str]) -> float:
    """The soonest of every required resolution's next bar-close — waking on
    the fastest one guarantees every slower one has also been re-checked by
    the time it actually needs fresh data (resolve_indicator_bars only reads
    bars_by_resolution, it doesn't care that a slower resolution's own bar
    hasn't closed yet — its last fetched value just holds steady, same as
    the chart's own multi-timeframe preview)."""
    now = time.time()
    return min((seconds_until_next_bar_close(r, now) for r in resolutions), default=30.0)
