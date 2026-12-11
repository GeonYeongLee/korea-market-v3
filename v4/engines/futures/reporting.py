"""Futures backtest reporting (render + CSV export)."""
from __future__ import annotations

import csv
from pathlib import Path

import numpy as np
from rich.console import Console
from rich.table import Table

from v4.engines.futures.models import NqPerformanceSummary, NqTrade, compute_monte_carlo


def render_nq_report(
    pess: NqPerformanceSummary,
    opti: NqPerformanceSummary | None = None,
    initial_capital: float = 50_000.0,
    console: Console | None = None,
) -> None:
    out = console or Console()
    if opti is not None:
        tbl = Table(title="NQ Quad-Alpha V1 Dual-Bounds Audit (Pessimistic vs Optimistic)", header_style="bold magenta")
        tbl.add_column("Metric", style="bold cyan")
        tbl.add_column("Pessimistic (SL First)", justify="right", style="red")
        tbl.add_column("Optimistic (TP First)", justify="right", style="green")
        tbl.add_column("Spread", justify="right", style="yellow")
        tbl.add_row("Total Trades", f"{pess.total_trades:,}", f"{opti.total_trades:,}", f"{opti.total_trades - pess.total_trades:+d}")
        tbl.add_row("Win Rate", f"{pess.win_rate:.1f}%", f"{opti.win_rate:.1f}%", f"{opti.win_rate - pess.win_rate:+.1f}%p")
        tbl.add_row("Total Net PnL", f"${pess.total_net_pnl:+,.2f}", f"${opti.total_net_pnl:+,.2f}", f"${opti.total_net_pnl - pess.total_net_pnl:+,.2f}")
        tbl.add_row("Profit Factor", f"{pess.profit_factor:.2f}", f"{opti.profit_factor:.2f}", f"{opti.profit_factor - pess.profit_factor:+.2f}")
        tbl.add_row("Max Drawdown", f"-${abs(pess.max_drawdown_usd):,.2f}", f"-${abs(opti.max_drawdown_usd):,.2f}", f"${opti.max_drawdown_usd - pess.max_drawdown_usd:+,.2f}")
        tbl.add_row("True Calendar Sharpe", f"{pess.calendar_sharpe:.2f}", f"{opti.calendar_sharpe:.2f}", f"{opti.calendar_sharpe - pess.calendar_sharpe:+.2f}")
        tbl.add_row("Active-Day Sharpe", f"{pess.active_sharpe:.2f}", f"{opti.active_sharpe:.2f}", f"{opti.active_sharpe - pess.active_sharpe:+.2f}")
        tbl.add_row("Ambiguous Bars", f"{pess.ambiguous_bars}", f"{opti.ambiguous_bars}", "-")
        out.print(tbl)
    else:
        tbl = Table(title=f"NQ Quad-Alpha V1 Summary ({pess.execution_mode.upper()})", header_style="bold cyan")
        tbl.add_column("Metric", style="bold")
        tbl.add_column("Value", justify="right")
        tbl.add_row("Trades", f"{pess.total_trades:,} ({pess.winning_trades}W / {pess.losing_trades}L)")
        tbl.add_row("Win Rate", f"{pess.win_rate:.2f}%")
        tbl.add_row("Total Net PnL", f"${pess.total_net_pnl:+,.2f}")
        tbl.add_row("Profit Factor", f"{pess.profit_factor:.2f}")
        tbl.add_row("Max Drawdown", f"-${abs(pess.max_drawdown_usd):,.2f} ({pess.max_drawdown_pct:.2f}%)")
        tbl.add_row("True Calendar Sharpe", f"{pess.calendar_sharpe:.2f}")
        tbl.add_row("Active-Day Sharpe", f"{pess.active_sharpe:.2f}")
        tbl.add_row("Avg Trade / Avg R", f"${pess.avg_trade_pnl:+,.2f} / {pess.avg_r:+.3f}R")
        out.print(tbl)
    ytbl = Table(title="Yearly Net PnL Breakdown (Pessimistic)", header_style="bold green")
    ytbl.add_column("Year", justify="center", style="cyan")
    ytbl.add_column("Net PnL ($)", justify="right")
    for yr, val in sorted(pess.yearly_pnl.items()):
        col = "green" if val >= 0 else "red"
        ytbl.add_row(str(yr), f"[{col}]${val:+,.2f}[/{col}]")
    out.print(ytbl)
    etbl = Table(title="Per-Engine Contribution Breakdown", header_style="bold blue")
    etbl.add_column("Engine", style="cyan")
    etbl.add_column("Trades", justify="right")
    etbl.add_column("Win Rate", justify="right")
    etbl.add_column("PF", justify="right")
    etbl.add_column("Net PnL ($)", justify="right")
    etbl.add_column("Avg Trade ($)", justify="right")
    for eng, st in sorted(pess.engine_stats.items()):
        col = "green" if st["net_pnl"] >= 0 else "red"
        etbl.add_row(
            eng, f"{int(st['trades']):,}", f"{st['win_rate']:.1f}%",
            f"{st['pf']:.2f}", f"[{col}]${st['net_pnl']:+,.2f}[/{col}]", f"${st['avg_pnl']:+,.2f}",
        )
    out.print(etbl)
    mc = compute_monte_carlo(np.array([t.net_pnl for t in pess.trades], dtype=np.float64), initial_capital=initial_capital)
    out.print(
        f"[bold cyan]Monte Carlo (10,000 trials):[/bold cyan] "
        f"Median MDD=${abs(mc['p50_mdd']):,.0f} | 95% MDD=${abs(mc['p95_mdd']):,.0f} | "
        f"99% MDD=${abs(mc['p99_mdd']):,.0f} | Ruin Prob={mc['ruin_prob_pct']:.3f}%"
    )


def export_nq_trades_csv(trades: list[NqTrade], path: str | Path) -> Path:
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow([
            "trade_id", "engine", "cme_date", "entry_dt", "exit_dt", "side",
            "nq", "mnq", "mnq_equiv", "entry_price", "exit_price", "sl_price", "tp_price",
            "points_pnl", "gross_pnl", "commission", "net_pnl", "r_multiple", "hold_bars", "exit_reason",
        ])
        for t in trades:
            writer.writerow([
                t.trade_id, t.engine, t.cme_date, t.entry_dt.isoformat(), t.exit_dt.isoformat(),
                "LONG" if t.direction > 0 else "SHORT",
                t.nq_contracts, t.mnq_contracts, t.total_mnq_equiv,
                f"{t.entry_price:.2f}", f"{t.exit_price:.2f}", f"{t.sl_price:.2f}", f"{t.tp_price:.2f}",
                f"{t.points_pnl:.2f}", f"{t.gross_pnl:.2f}", f"{t.commission:.2f}", f"{t.net_pnl:.2f}",
                f"{t.r_multiple:.3f}", t.hold_bars, t.exit_reason,
            ])
    return out_path
