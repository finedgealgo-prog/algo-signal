"""
Python port of algo-admin's src/pages/Simulator/signal/Chart.tsx —
buildAlignmentIndex / resolveIndicatorBars / alignSeriesToDisplay /
resolveSignalOperandSeries / evaluateSignalConditionRow /
evaluateSignalConditionRows — so the live executor evaluates a saved
strategy's Entry/Exit ConditionRow[] chains exactly the way the chart's own
"Test Signal" does, including multi-timeframe indicators (an indicator
pinned to its own Candle Interval "holds" its last confirmed value across
every faster-resolution bar until its own next close, matching the chart's
in-browser preview and Chart.tsx's own comment: "same idea as live engine
reading it fresh at every base-cadence wake").

Ported field-for-field rather than re-derived, since any divergence here
would make live behavior disagree with what the user saw when they built/
tested the strategy on the chart. The only structural difference from the
chart: this only needs the verdict on the LAST display bar per wake, not a
full historical boolean array to draw arrows with — but the alignment
machinery underneath is identical, since a "cross" on the last bar still
depends on the previous bar's aligned values.
"""

from __future__ import annotations

import math
from typing import Any

from features.indicator_alerts import (
    _ema,
    _rolling_average,
    compute_rsi,
    compute_supertrend_line,
    compute_supertrend_trend,
)

Bar = dict[str, Any]
Indicator = dict[str, Any]
ConditionRow = dict[str, Any]

SUPERTREND_LENGTH_DEFAULT = 10
SUPERTREND_FACTOR_DEFAULT = 3.0
DEFAULT_PERIOD = 14

_BUY_SUFFIX = " Buy Signal"
_SELL_SUFFIX = " Sell Signal"
# Only Supertrend has a real flip-detection implementation on the chart side
# (ConditionBuilder.tsx's FLIP_CAPABLE_SCHEMA_KEYS) — matched here so an
# unsupported indicator's derived Buy/Sell operand resolves to "never fires"
# rather than a wrong guess, same as the frontend.
_FLIP_CAPABLE_TYPES = {"superTrend"}

_CANDLE_INTERVAL_TO_RESOLUTION = {
    "1 minute": "1",
    "3 minutes": "3",
    "5 minutes": "5",
    "15 minutes": "15",
    "30 minutes": "30",
    "1 hour": "60",
    "1 day": "1D",
}


def _indicator_name(indicator: Indicator) -> str:
    return str(indicator.get("name") or indicator.get("label") or "")


def _num(value: Any, default: float) -> float:
    try:
        f = float(value)
        return f if f == f else default  # filters NaN
    except (TypeError, ValueError):
        return default


def _closes(bars: list[Bar]) -> list[float]:
    return [float(b["close"]) for b in bars]


def _none_to_nan(values: list[float | None]) -> list[float]:
    return [float("nan") if v is None else float(v) for v in values]


def build_alignment_index(display_bars: list[Bar], other_bars: list[Bar]) -> list[int]:
    """Mirrors buildAlignmentIndex — for each display bar, the index into
    `other_bars` of the latest other-resolution bar that has already closed
    at or before that display bar's time (-1 if none yet)."""
    result = [-1] * len(display_bars)
    j = -1
    for i, d in enumerate(display_bars):
        while j + 1 < len(other_bars) and other_bars[j + 1]["time"] <= d["time"]:
            j += 1
        result[i] = j
    return result


def align_series_to_display(series: list[float], align_index: list[int] | None) -> list[float]:
    """Mirrors alignSeriesToDisplay."""
    if align_index is None:
        return series
    return [series[idx] if idx >= 0 else float("nan") for idx in align_index]


def resolve_indicator_bars(
    indicator: Indicator,
    display_bars: list[Bar],
    display_resolution: str,
    bars_by_resolution: dict[str, list[Bar]],
) -> tuple[list[Bar], list[int] | None]:
    """Mirrors Chart.tsx's resolveIndicatorBars."""
    candle_interval = (indicator.get("config") or {}).get("candleInterval")
    own_resolution = _CANDLE_INTERVAL_TO_RESOLUTION.get(candle_interval) if isinstance(candle_interval, str) else None
    if not own_resolution or own_resolution == display_resolution:
        return display_bars, None
    own_bars = bars_by_resolution.get(own_resolution, [])
    return own_bars, build_alignment_index(display_bars, own_bars)


def resolve_operand_series(
    field: str,
    indicators: list[Indicator],
    bars: list[Bar],
    display_resolution: str,
    bars_by_resolution: dict[str, list[Bar]],
) -> list[float]:
    """Mirrors resolveSignalOperandSeries — returns a series aligned 1:1
    with `bars` (NaN for anything unresolvable, matching the chart's own
    "non-matching rather than a wrong 0" behavior)."""
    field_stripped = field.strip()
    if field_stripped != "":
        try:
            literal = float(field_stripped)
            return [literal] * len(bars)
        except ValueError:
            pass

    if field == "Current Close":
        return [float(b["close"]) for b in bars]
    if field == "Current Open":
        return [float(b["open"]) for b in bars]
    if field == "Current High":
        return [float(b["high"]) for b in bars]
    if field == "Current Low":
        return [float(b["low"]) for b in bars]
    if field == "Current Volume":
        return [float(b.get("volume") or 0) for b in bars]
    if field == "True":
        return [1.0] * len(bars)
    if field == "False":
        return [0.0] * len(bars)

    if field.endswith(_BUY_SUFFIX) or field.endswith(_SELL_SUFFIX):
        is_buy = field.endswith(_BUY_SUFFIX)
        suffix_len = len(_BUY_SUFFIX) if is_buy else len(_SELL_SUFFIX)
        name = field[: len(field) - suffix_len]
        indicator = next((ind for ind in indicators if _indicator_name(ind) == name), None)
        if indicator and indicator.get("type") in _FLIP_CAPABLE_TYPES:
            own_bars, align_index = resolve_indicator_bars(indicator, bars, display_resolution, bars_by_resolution)
            if len(own_bars) < 2:
                return [0.0] * len(bars)
            cfg = indicator.get("config") or {}
            length = int(_num(cfg.get("noOfCandles"), SUPERTREND_LENGTH_DEFAULT))
            factor = _num(cfg.get("multiplier"), SUPERTREND_FACTOR_DEFAULT)
            trend = compute_supertrend_trend(own_bars, length, factor)
            flips = [0.0] * len(own_bars)
            for i in range(1, len(own_bars)):
                flipped_up = trend[i - 1] == -1 and trend[i] == 1
                flipped_down = trend[i - 1] == 1 and trend[i] == -1
                flips[i] = 1.0 if (flipped_up if is_buy else flipped_down) else 0.0
            return align_series_to_display(flips, align_index)
        return [0.0] * len(bars)

    indicator = next((ind for ind in indicators if _indicator_name(ind) == field), None)
    if indicator:
        own_bars, align_index = resolve_indicator_bars(indicator, bars, display_resolution, bars_by_resolution)
        if not own_bars:
            return [float("nan")] * len(bars)
        cfg = indicator.get("config") or {}
        period = int(_num(cfg.get("noOfCandles"), DEFAULT_PERIOD))
        closes = _closes(own_bars)
        itype = indicator.get("type")
        if itype == "simpleMovingAverage":
            series = _none_to_nan(_rolling_average(closes, period))
        elif itype == "exponentialMovingAverage":
            series = _none_to_nan(_ema(closes, period))
        elif itype == "relativeStrengthIndex":
            series = _none_to_nan(compute_rsi(own_bars, period))
        elif itype == "superTrend":
            length = int(_num(cfg.get("noOfCandles"), SUPERTREND_LENGTH_DEFAULT))
            factor = _num(cfg.get("multiplier"), SUPERTREND_FACTOR_DEFAULT)
            series = compute_supertrend_line(own_bars, length, factor)
        else:
            return [float("nan")] * len(bars)
        return align_series_to_display(series, align_index)

    return [float("nan")] * len(bars)


def _evaluate_row_at(operator: str, left: list[float], right: list[float], i: int) -> bool:
    """Mirrors evaluateSignalConditionRow."""
    l = left[i]
    r = right[i]
    if not math.isfinite(l) or not math.isfinite(r):
        return False
    if operator == "==":
        return l == r
    if operator == ">":
        return l > r
    if operator == "<":
        return l < r
    if operator == ">=":
        return l >= r
    if operator == "<=":
        return l <= r
    if operator in ("crosses_above", "crosses_below"):
        if i == 0:
            return False
        pl, pr = left[i - 1], right[i - 1]
        if not math.isfinite(pl) or not math.isfinite(pr):
            return False
        return (pl <= pr and l > r) if operator == "crosses_above" else (pl >= pr and l < r)
    return False


def evaluate_condition_rows_last_bar(
    rows: list[ConditionRow],
    indicators: list[Indicator],
    bars: list[Bar],
    display_resolution: str,
    bars_by_resolution: dict[str, list[Bar]],
) -> bool:
    """Mirrors evaluateSignalConditionRows, but only returns the verdict for
    `bars`' LAST index — all the live executor ever needs on a fresh
    bar-close wake, since every operand series here is already aligned 1:1
    with `bars` (see resolve_operand_series)."""
    if not rows or not bars:
        return False
    i = len(bars) - 1

    series_cache: dict[str, list[float]] = {}

    def get_series(field: str) -> list[float]:
        cached = series_cache.get(field)
        if cached is None:
            cached = resolve_operand_series(field, indicators, bars, display_resolution, bars_by_resolution)
            series_cache[field] = cached
        return cached

    row_matches: list[bool] = []
    for row in rows:
        left = get_series(str(row.get("leftField", "")))
        right = get_series(str(row.get("rightField", "")))
        row_matches.append(_evaluate_row_at(str(row.get("operator", "")), left, right, i))

    acc = row_matches[0]
    for i2 in range(1, len(rows)):
        combinator = rows[i2 - 1].get("logicalOperator", "AND")
        acc = (acc or row_matches[i2]) if combinator == "OR" else (acc and row_matches[i2])
    return acc


def required_resolutions(indicators: list[Indicator], display_resolution: str) -> set[str]:
    """Every distinct resolution this strategy's indicators need bars for,
    including the display resolution itself (Current Close/Open/High/Low
    operands and any indicator left on 'Same as chart' both read it)."""
    resolutions = {display_resolution}
    for ind in indicators:
        candle_interval = (ind.get("config") or {}).get("candleInterval")
        resolution = _CANDLE_INTERVAL_TO_RESOLUTION.get(candle_interval) if isinstance(candle_interval, str) else None
        if resolution:
            resolutions.add(resolution)
    return resolutions
