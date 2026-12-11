"""Compatibility Shim forwarding `engine.trade_reporter` to `v4.app.trade_reporting` (removed in Phase 3)."""
from __future__ import annotations

from v4.app.trade_reporting import (
    export_trades_to_csv,
    load_symbol_map,
    render_trades_table,
    save_backtest_reports,
)

__all__ = [
    "export_trades_to_csv",
    "load_symbol_map",
    "render_trades_table",
    "save_backtest_reports",
]
