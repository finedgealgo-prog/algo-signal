"""
Live signal-driven strategy execution — fully isolated from algo.trade.

Nothing here writes to algo_trades or any collection algo.trade's own
_LiveFastMonitorSupervisor polls; every session this package manages lives in
its own `signal_live_trades` collection with its own background loop
(supervisor.py), so algo.trade never sees or "manages" a signal-driven trade.

Reused, read-only, from shared/features/ (genuinely common code, already
symlinked into both algo.trade and algo.signals — see signal_main.py's own
docstring): indicator math (indicator_alerts.py), live option chain/strike
resolution (live_option_chain.py), lot size (mongo_data.py), and the single
broker-order-placement primitive (order_execution.py). Everything that
orchestrates WHEN to enter/exit (condition_engine.py, executor.py,
supervisor.py) and HOW state is tracked (signal_live_trades) is new, and
lives only here.
"""
