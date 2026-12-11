"""Compatibility Shim forwarding `engine.metrics` to `v4.app.reporting` (removed in Phase 3)."""
from __future__ import annotations

from v4.app.reporting import (
    PerformanceSummary,
    calculate_performance,
    render_dual_bounds_table,
    render_exit_distribution_table,
)

__all__ = [
    "PerformanceSummary",
    "calculate_performance",
    "render_dual_bounds_table",
    "render_exit_distribution_table",
]
