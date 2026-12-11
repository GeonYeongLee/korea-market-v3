"""Application Wiring & CLI Entry Package (`v4/app/__init__.py`)."""
from __future__ import annotations

from v4.app.bootstrap import acquire_runtime_locks, discover_plugins, resolve_account_profile
from v4.app.plugins import SpotEnginePlugin
from v4.app.reporting import PerformanceSummary, calculate_performance
from v4.app.trade_reporting import (
    export_trades_to_csv,
    load_symbol_map,
    render_trades_table,
    save_backtest_reports,
)

__all__ = [
    "PerformanceSummary",
    "SpotEnginePlugin",
    "acquire_runtime_locks",
    "calculate_performance",
    "discover_plugins",
    "export_trades_to_csv",
    "load_symbol_map",
    "render_trades_table",
    "resolve_account_profile",
    "save_backtest_reports",
]
