"""Backtest performance metrics and trade reporting package for Korea Market v4."""

from .metrics import (
    PerformanceSummary,
    calculate_performance,
    render_dual_bounds_table,
    render_exit_distribution_table,
)
from .trade_reporter import export_trades_to_csv, render_trades_table, save_backtest_reports

__all__ = [
    "PerformanceSummary",
    "calculate_performance",
    "export_trades_to_csv",
    "render_dual_bounds_table",
    "render_exit_distribution_table",
    "render_trades_table",
    "save_backtest_reports",
]
