"""
Rich Console & CSV Report Rendering for Korea Market v4 Backtest CLI.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from rich.console import Console
from rich.panel import Panel

from v4.reporting.metrics import (
    PerformanceSummary,
    render_dual_bounds_table,
    render_exit_distribution_table,
)
from v4.reporting.trade_reporter import render_trades_table, save_backtest_reports
from v4.strategy.factory import resolve_strategy_name


def render_init_banner(
    out: Console,
    args: argparse.Namespace,
    data_dir: str,
    capital: float,
) -> None:
    """Prints the v4 backtest initialization Rich panel."""
    strat_name = resolve_strategy_name(args)
    if strat_name == "day2_gapdown":
        slots_info = f"Fixed ({int(getattr(args, 'day2_slots', 2) or 2)} slots)"
    elif strat_name == "open_panic_mr":
        slots_info = f"Fixed ({int(getattr(args, 'open_slots', 2) or 2)} slots)"
    elif strat_name == "intraday_combined":
        o_s = int(getattr(args, "open_slots", 2) or 2)
        d_s = int(getattr(args, "day2_slots", 2) or 2)
        slots_info = f"Fixed (open {o_s} / day2 {d_s} slots)"
    elif strat_name == "all":
        a_s = int(getattr(args, "anchor_slots", 2) or 2)
        o_s = int(getattr(args, "open_slots", 2) or 2)
        d_s = int(getattr(args, "day2_slots", 2) or 2)
        slots_info = f"Fixed (anchor {a_s} / open {o_s} / day2 {d_s} slots)"
    elif strat_name == "combined":
        a_s = int(getattr(args, "anchor_slots", 2) or 2)
        d_s = int(getattr(args, "day2_slots", 2) or 2)
        slots_info = f"Fixed (anchor {a_s} / day2 {d_s} slots)"
    else:
        slots_info = f"Fixed ({int(getattr(args, 'anchor_slots', 2) or 2)} slots)"

    out.print(
        Panel(
            f"[bold cyan]Korea Market v4 Unified Backtest Engine[/bold cyan]\n"
            f"• Exec Mode : [yellow]{args.mode.upper()}[/yellow] | Strategy: [yellow]{strat_name}[/yellow]\n"
            f"• Sizing    : [green]{slots_info}[/green]\n"
            f"• Range     : [white]{args.start or 'Full'} ~ {args.end or 'Latest'}[/white]\n"
            f"• Capital   : [white]{capital:,.0f} KRW[/white]\n"
            f"• Data Dir  : [dim]{data_dir}[/dim]",
            title="[bold green]🚀 Initializing Unified v4 Simulation[/bold green]",
            expand=False,
        )
    )


def render_single_report(
    out: Console,
    args: argparse.Namespace,
    summary: PerformanceSummary,
) -> None:
    """Renders single-mode Rich tables and optional CSV export."""
    strat_name = resolve_strategy_name(args)
    out.print(summary.render_rich_table())
    out.print(render_exit_distribution_table(summary))
    out.print(render_trades_table(summary.trades))
    if not args.no_export:
        save_backtest_reports(
            summary.trades, strat_name, args.start, args.end, args.mode, args.export_csv, out
        )


def render_dual_report(
    out: Console,
    args: argparse.Namespace,
    pess: PerformanceSummary,
    opti: PerformanceSummary,
    capital: float,
) -> None:
    """Renders Dual-Bounds Rich tables, ambiguity verdict panel, and optional CSV exports."""
    strat_name = resolve_strategy_name(args)
    out.print("")
    out.print(render_dual_bounds_table(pess, opti))
    out.print("")
    out.print(render_exit_distribution_table(pess, opti))

    pnl_spread = opti.total_net_pnl - pess.total_net_pnl
    spread_pct = (pnl_spread / capital) * 100.0 if capital > 0.0 else 0.0
    if spread_pct <= 3.0:
        verdict = f"[bold green]🛡️ High Robustness Passed (Ambiguity Spread: {spread_pct:.2f}%)[/bold green]"
    elif spread_pct <= 10.0:
        verdict = f"[bold yellow]⚠️ Moderate Sensitivity (Ambiguity Spread: {spread_pct:.2f}%)[/bold yellow]"
    else:
        verdict = (
            f"[bold red]🚨 High Ambiguity Warning (Ambiguity Spread: {spread_pct:.2f}%)[/bold red]"
        )
    out.print(Panel(verdict, title="Verdict", expand=False))

    out.print("")
    out.print(render_trades_table(pess.trades))
    if not args.no_export:
        out.print("")
        base_csv = getattr(args, "export_csv", None)
        p_path = Path(base_csv) if base_csv else None
        p_custom = f"{p_path.with_suffix('')}_pessimistic{p_path.suffix}" if p_path else None
        o_custom = f"{p_path.with_suffix('')}_optimistic{p_path.suffix}" if p_path else None
        save_backtest_reports(
            pess.trades, strat_name, args.start, args.end, "pessimistic", p_custom, out
        )
        save_backtest_reports(
            opti.trades, strat_name, args.start, args.end, "optimistic", o_custom, out
        )
