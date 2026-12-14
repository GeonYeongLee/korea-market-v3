"""
Rich Console & CSV Report Rendering for Korea Market v4 Backtest CLI.
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from engine.metrics import (
    PerformanceSummary,
    calculate_performance,
    render_dual_bounds_table,
    render_exit_distribution_table,
)
from engine.trade_reporter import render_trades_table, save_backtest_reports
from v4.models import TradeRecord
from v4.strategy.factory import resolve_strategy_name

logger = logging.getLogger(__name__)


def _strategy_label(args: argparse.Namespace) -> str:
    try:
        return resolve_strategy_name(args)
    except ValueError:
        logger.debug(
            "resolve_strategy_name rejected args; falling back to raw label fields", exc_info=True
        )
        return str(getattr(args, "strategy", None) or getattr(args, "scanner", "all_weather"))


def render_strategy_attribution(
    out: Console,
    trades: list[TradeRecord],
    capital: float,
    label: str = "Strategy Attribution",
) -> None:
    """Renders per-strategy breakdown when multiple `strategy_id`s are present."""
    by_strat: dict[str, list[TradeRecord]] = {}
    for t in trades:
        sid = t.strategy_id or "default"
        by_strat.setdefault(sid, []).append(t)
    if len(by_strat) <= 1:
        return

    tbl = Table(title=f"📊 {label}", show_lines=False)
    tbl.add_column("Strategy", style="cyan")
    tbl.add_column("Trades", justify="right")
    tbl.add_column("Win Rate", justify="right")
    tbl.add_column("Net PnL (KRW)", justify="right")
    tbl.add_column("PF", justify="right")
    tbl.add_column("MDD", justify="right")
    for sid in sorted(by_strat.keys()):
        sub = calculate_performance(by_strat[sid], initial_capital=capital)
        pnl_style = "green" if sub.total_net_pnl >= 0 else "red"
        tbl.add_row(
            sid,
            str(sub.total_trades),
            f"{sub.win_rate * 100.0:.1f}%",
            f"[{pnl_style}]{sub.total_net_pnl:+,.0f}[/{pnl_style}]",
            f"{sub.profit_factor:.2f}",
            f"{sub.max_drawdown_pct * 100.0:.2f}%",
        )
    out.print(tbl)


def render_init_banner(
    out: Console,
    args: argparse.Namespace,
    data_dir: str,
    capital: float,
) -> None:
    """Prints the v4 backtest initialization Rich panel."""
    strat_name = _strategy_label(args)
    slots = getattr(args, "slots", None)
    strict_parity = bool(getattr(args, "strict_v3_parity", False))
    if strat_name == "anchor_overnight":
        slots_info = f"Fixed ({slots or 2} slots / regime scanner + KRX open-gap exit)"
    elif strat_name == "combined":
        slots_info = f"Relay (all_weather 15:15 + anchor_overnight {slots or 2} slots)"
    else:
        slots_info = (
            "Dynamic (2 slots / All-Weather)" if slots is None else f"Fixed ({slots} slots)"
        )
    parity_info = " | Parity: [red]STRICT_V3[/red]" if strict_parity else ""

    out.print(
        Panel(
            f"[bold cyan]Korea Market v4 Unified Backtest Engine[/bold cyan]\n"
            f"• Exec Mode : [yellow]{args.mode.upper()}[/yellow] | Strategy: [yellow]{strat_name}[/yellow]{parity_info}\n"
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
    capital: float = 10_000_000.0,
) -> None:
    """Renders single-mode Rich tables and optional CSV export."""
    strat_name = _strategy_label(args)
    out.print(summary.render_rich_table())
    out.print(render_exit_distribution_table(summary))
    render_strategy_attribution(out, summary.trades, capital)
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
    strat_name = _strategy_label(args)
    out.print("")
    out.print(render_dual_bounds_table(pess, opti))
    out.print("")
    out.print(render_exit_distribution_table(pess, opti))
    render_strategy_attribution(
        out, pess.trades, capital, label="Strategy Attribution (Pessimistic)"
    )
    render_strategy_attribution(
        out, opti.trades, capital, label="Strategy Attribution (Optimistic)"
    )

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
