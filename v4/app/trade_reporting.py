"""Currency-Aware Trade Tables, CSV Exporter & Backtest Report Renderers (`v4/app/trade_reporting.py`)."""
from __future__ import annotations

import argparse
import csv
import os
from typing import Dict, List, Optional

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from v4.adapters.common.krx_symbols import load_market_map
from v4.app.reporting import (
    PerformanceSummary,
    _fmt_money,
    calculate_performance,
    render_dual_bounds_table,
    render_exit_distribution_table,
)
from v4.core.assets import Currency
from v4.core.models import TradeRecord


def load_symbol_map(market_map_path: str = "data/metadata/market_map.json") -> Dict[str, str]:
    """Builds `{symbol: name}` lookup from an explicit metadata JSON file."""
    data = load_market_map(market_map_path)
    out: Dict[str, str] = {}
    for code, entry in data.items():
        if isinstance(entry, dict):
            out[str(code)] = str(entry.get("name", ""))
        elif isinstance(entry, str):
            out[str(code)] = entry
    return out


def render_trades_table(
    trades: List[TradeRecord],
    symbol_map: Optional[Dict[str, str]] = None,
    max_display: int = 50,
    *,
    currency: Currency = Currency.KRW,
    market_map_path: str = "data/metadata/market_map.json",
) -> Table:
    smap = symbol_map if symbol_map is not None else load_symbol_map(market_map_path)
    px_fmt = ",.2f" if currency == Currency.USD else ",.0f"
    table = Table(title="📋 Trade-by-Trade Ledger (Ordered by Entry Time)", show_header=True, header_style="bold cyan")
    table.add_column("#", justify="right", style="dim")
    table.add_column("Date", style="white")
    table.add_column("Code", style="cyan")
    table.add_column("Stock Name", style="white")
    table.add_column("Entry", justify="center")
    table.add_column("Exit", justify="center")
    table.add_column("Entry Px", justify="right")
    table.add_column("Exit Px", justify="right")
    table.add_column("Qty", justify="right")
    table.add_column("Ret%", justify="right")
    table.add_column(f"Net PnL ({currency.value})", justify="right")
    table.add_column("Reason", style="yellow")
    table.add_column("MFE / MAE", justify="right")

    ordered = sorted(trades, key=lambda x: (x.entry_dt, x.trade_id))
    display = ordered[-max_display:] if (max_display > 0 and len(ordered) > max_display) else ordered
    if max_display > 0 and len(ordered) > max_display:
        table.caption = f"총 {len(ordered)}건 중 최근 {max_display}건 표시 (전체 상세 내역은 CSV 보고서를 확인하세요)"

    start_idx = len(ordered) - len(display) + 1
    for i, t in enumerate(display, start_idx):
        name = smap.get(t.symbol, t.symbol)
        pnl_style = "green" if t.net_pnl > 0 else ("red" if t.net_pnl < 0 else "dim")
        ret_str = f"[{pnl_style}]{t.return_pct * 100:+.2f}%[/{pnl_style}]"
        pnl_str = f"[{pnl_style}]{_fmt_money(t.net_pnl, currency, signed=True).rsplit(' ', 1)[0]}[/{pnl_style}]"
        table.add_row(
            str(i), t.entry_dt.strftime("%Y-%m-%d"), t.symbol, name[:14],
            t.entry_dt.strftime("%H:%M"), t.exit_dt.strftime("%H:%M"),
            format(t.entry_price, px_fmt), format(t.exit_price, px_fmt),
            f"{t.quantity:,}", ret_str, pnl_str, t.exit_reason,
            f"{t.mfe_pct * 100:+.1f}% / {t.mae_pct * 100:+.1f}%",
        )
    return table


def export_trades_to_csv(
    trades: List[TradeRecord],
    csv_path: str,
    symbol_map: Optional[Dict[str, str]] = None,
    *,
    market_map_path: str = "data/metadata/market_map.json",
) -> str:
    smap = symbol_map if symbol_map is not None else load_symbol_map(market_map_path)
    parent = os.path.dirname(os.path.abspath(csv_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    fieldnames = [
        "trade_id", "symbol", "name", "entry_dt", "entry_price",
        "exit_dt", "exit_price", "quantity", "holding_min",
        "return_pct", "gross_pnl", "net_pnl", "exit_reason",
        "mae_pct", "mfe_pct",
    ]
    sorted_trades = sorted(trades, key=lambda x: (x.entry_dt, x.trade_id))
    with open(csv_path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for t in sorted_trades:
            writer.writerow({
                "trade_id": t.trade_id,
                "symbol": t.symbol,
                "name": smap.get(t.symbol, t.symbol),
                "entry_dt": t.entry_dt.strftime("%Y-%m-%d %H:%M"),
                "entry_price": int(round(t.entry_price)) if float(t.entry_price).is_integer() else round(t.entry_price, 2),
                "exit_dt": t.exit_dt.strftime("%Y-%m-%d %H:%M"),
                "exit_price": int(round(t.exit_price)) if float(t.exit_price).is_integer() else round(t.exit_price, 2),
                "quantity": t.quantity,
                "holding_min": round(t.holding_seconds / 60.0, 1),
                "return_pct": round(t.return_pct * 100, 2),
                "gross_pnl": int(round(t.gross_pnl)) if float(t.gross_pnl).is_integer() else round(t.gross_pnl, 2),
                "net_pnl": int(round(t.net_pnl)) if float(t.net_pnl).is_integer() else round(t.net_pnl, 2),
                "exit_reason": t.exit_reason,
                "mae_pct": round(t.mae_pct * 100, 2),
                "mfe_pct": round(t.mfe_pct * 100, 2),
            })
    return csv_path


def save_backtest_reports(
    trades: List[TradeRecord],
    strat_name: str,
    start_date: str,
    end_date: str,
    mode: str,
    custom_csv_path: Optional[str] = None,
    console: Optional[Console] = None,
    *,
    reports_dir: str = "reports",
) -> str:
    os.makedirs(reports_dir, exist_ok=True)
    if custom_csv_path:
        csv_path = custom_csv_path
    else:
        s_clean = str(start_date or "start").replace("-", "")
        e_clean = str(end_date or "end").replace("-", "")
        csv_path = os.path.join(reports_dir, f"trades_{strat_name}_{s_clean}_{e_clean}_{mode}.csv")
    export_trades_to_csv(trades, csv_path)
    if console is not None:
        console.print(f"[bold green]💾 Saved trade ledger CSV ->[/bold green] [white]{csv_path}[/white] ({len(trades)} trades)")
    return csv_path


def render_strategy_attribution(
    out: Console, trades: List[TradeRecord], capital: float, label: str = "Strategy Attribution", currency: Currency = Currency.KRW,
) -> None:
    by_strat: Dict[str, List[TradeRecord]] = {}
    for t in trades:
        by_strat.setdefault(t.strategy_id or "default", []).append(t)
    if len(by_strat) <= 1:
        return
    tbl = Table(title=f"📊 {label}", show_lines=False)
    tbl.add_column("Strategy", style="cyan")
    tbl.add_column("Trades", justify="right")
    tbl.add_column("Win Rate", justify="right")
    tbl.add_column(f"Net PnL ({currency.value})", justify="right")
    tbl.add_column("PF", justify="right")
    tbl.add_column("MDD", justify="right")
    for sid in sorted(by_strat):
        sub = calculate_performance(by_strat[sid], initial_capital=capital, currency=currency)
        pnl_style = "green" if sub.total_net_pnl >= 0 else "red"
        tbl.add_row(
            sid, str(sub.total_trades), f"{sub.win_rate * 100.0:.1f}%",
            f"[{pnl_style}]{_fmt_money(sub.total_net_pnl, currency, signed=True).rsplit(' ', 1)[0]}[/{pnl_style}]",
            f"{sub.profit_factor:.2f}", f"{sub.max_drawdown_pct * 100.0:.2f}%",
        )
    out.print(tbl)


def render_init_banner(out: Console, args: argparse.Namespace, data_dir: str, capital: float, strat_name: str, currency: Currency = Currency.KRW) -> None:
    slots = getattr(args, "slots", None)
    strict_parity = bool(getattr(args, "strict_v3_parity", False))
    if strat_name == "anchor_overnight":
        slots_info = f"Fixed ({slots or 2} slots / NXT 08:00 +7% TP + KRX 09:00)"
    elif strat_name == "combined":
        slots_info = f"Relay (all_weather 15:15 + anchor_overnight {slots or 2} slots)"
    else:
        slots_info = "Dynamic (2 slots / All-Weather)" if slots is None else f"Fixed ({slots} slots)"
    parity_info = " | Parity: [red]STRICT_V3[/red]" if strict_parity else ""
    out.print(Panel(
        f"[bold cyan]Korea Market v4 Unified Backtest Engine[/bold cyan]\n"
        f"• Exec Mode : [yellow]{args.mode.upper()}[/yellow] | Strategy: [yellow]{strat_name}[/yellow]{parity_info}\n"
        f"• Sizing    : [green]{slots_info}[/green]\n"
        f"• Range     : [white]{args.start or 'Full'} ~ {args.end or 'Latest'}[/white]\n"
        f"• Capital   : [white]{_fmt_money(capital, currency)}[/white]\n"
        f"• Data Dir  : [dim]{data_dir}[/dim]",
        title="[bold green]🚀 Initializing Unified v4 Simulation[/bold green]", expand=False,
    ))


def render_single_report(out: Console, args: argparse.Namespace, summary: PerformanceSummary, strat_name: str, capital: float = 10_000_000.0) -> None:
    out.print(summary.render_rich_table())
    out.print(render_exit_distribution_table(summary))
    render_strategy_attribution(out, summary.trades, capital, currency=summary.currency)
    out.print(render_trades_table(summary.trades, currency=summary.currency))
    if not getattr(args, "no_export", False):
        save_backtest_reports(summary.trades, strat_name, args.start, args.end, args.mode, getattr(args, "export_csv", None), out)


def render_dual_report(out: Console, args: argparse.Namespace, pess: PerformanceSummary, opti: PerformanceSummary, strat_name: str, capital: float) -> None:
    out.print("")
    out.print(render_dual_bounds_table(pess, opti, initial_capital=capital))
    out.print("")
    out.print(render_exit_distribution_table(pess, opti))
    render_strategy_attribution(out, pess.trades, capital, label="Strategy Attribution (Pessimistic)", currency=pess.currency)
    render_strategy_attribution(out, opti.trades, capital, label="Strategy Attribution (Optimistic)", currency=opti.currency)
    spread_pct = ((opti.total_net_pnl - pess.total_net_pnl) / capital * 100.0) if capital > 0.0 else 0.0
    if spread_pct <= 3.0:
        verdict = f"[bold green]🛡️ High Robustness Passed (Ambiguity Spread: {spread_pct:.2f}%)[/bold green]"
    elif spread_pct <= 10.0:
        verdict = f"[bold yellow]⚠️ Moderate Sensitivity (Ambiguity Spread: {spread_pct:.2f}%)[/bold yellow]"
    else:
        verdict = f"[bold red]🚨 High Ambiguity Warning (Ambiguity Spread: {spread_pct:.2f}%)[/bold red]"
    out.print(Panel(verdict, title="Verdict", expand=False))
    out.print("")
    out.print(render_trades_table(pess.trades, currency=pess.currency))
    if not getattr(args, "no_export", False):
        out.print("")
        base_csv = getattr(args, "export_csv", None)
        p_csv = f"{os.path.splitext(base_csv)[0]}_pessimistic{os.path.splitext(base_csv)[1]}" if base_csv else None
        o_csv = f"{os.path.splitext(base_csv)[0]}_optimistic{os.path.splitext(base_csv)[1]}" if base_csv else None
        save_backtest_reports(pess.trades, strat_name, args.start, args.end, "pessimistic", p_csv, out)
        save_backtest_reports(opti.trades, strat_name, args.start, args.end, "optimistic", o_csv, out)
