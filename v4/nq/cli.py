"""CLI Handlers for NQ Quad-Alpha V1 (`nq-backtest`, `nq-audit`, `nq-check-live`, `nq-live`)."""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from rich.console import Console
from rich.panel import Panel

from audit.nq_verifier import NqContractAuditor
from v4.nq.backtester import export_nq_trades_csv, render_nq_report, run_nq_backtest
from v4.nq.data_loader import compute_causal_features, load_nq_parquet_bars
from v4.nq.models import NqQuadConfig


def cmd_nq_backtest(args: argparse.Namespace, console: Console) -> None:
    profile = str(getattr(args, "profile", "dual_core"))
    risk_scale = float(getattr(args, "risk_scale", 1.0))
    cfg = NqQuadConfig.from_profile(
        profile=profile,
        risk_scale=risk_scale,
        initial_capital=float(args.capital),
        mnq_only=bool(args.mnq_only),
        moc_variant=str(args.moc_mode),
        slippage_mult=float(args.slip_mult),
    )
    console.rule(
        f"[bold cyan]NQ {profile.upper()} Backtest ({args.start_year}-{args.end_year} | "
        f"Mode={args.mode} | Scale={risk_scale:.2f}x | Slip={args.slip_mult}x | MOC={args.moc_mode})[/bold cyan]"
    )
    df = load_nq_parquet_bars(start_year=args.start_year, end_year=args.end_year, data_dir=args.data_dir)
    engine = str(getattr(args, "engine", "fast") or "fast").strip().lower()
    if engine == "event":
        from v4.nq.factory import build_replay_futures_plugin

        plugin = build_replay_futures_plugin(df=df, config=cfg)
        summary = asyncio.run(plugin.run())
        bal = plugin.get_balance()
        console.print(
            f"[bold green]Event-Replay Complete ({plugin.descriptor.plugin_id})[/bold green] | "
            f"trades={summary.trade_count} | net_pnl=${summary.total_net_pnl:+,.2f} | "
            f"equity=${bal.total_equity:,.2f}"
        )
        return

    feat = compute_causal_features(df)

    if args.mode == "dual":
        pess = run_nq_backtest(df, config=cfg, execution_mode="pessimistic", precomputed=feat)
        opti = run_nq_backtest(df, config=cfg, execution_mode="optimistic", precomputed=feat)
        render_nq_report(pess, opti=opti, initial_capital=cfg.initial_capital, console=console)
        primary_res = pess
    else:
        primary_res = run_nq_backtest(df, config=cfg, execution_mode=args.mode, precomputed=feat)
        render_nq_report(primary_res, opti=None, initial_capital=cfg.initial_capital, console=console)

    if args.export_csv:
        out_path = export_nq_trades_csv(primary_res.trades, Path(args.export_csv))
        console.print(f"[green]Exported {len(primary_res.trades)} NQ trades to {out_path}[/green]")


def cmd_nq_audit(console: Console) -> None:
    rep = NqContractAuditor().audit()
    console.print(rep.render_table())
    if rep.passed:
        console.print(Panel(
            f"[bold green]✅ ALL {rep.passed_count}/{rep.total_count} NQ CONTRACTS PASSED[/bold green]",
            title="NQ Contract Audit Approved", expand=False,
        ))
        sys.exit(0)
    console.print(Panel("[bold red]❌ NQ AUDIT FAILED[/bold red]", title="Rejected", expand=False))
    sys.exit(1)


def cmd_nq_check_live(args: argparse.Namespace) -> None:
    from check_nq_live_readiness import run_nq_preflight_checks
    broker_type = "mock" if getattr(args, "dry_run", False) else str(getattr(args, "broker", "mock") or "mock").strip().lower()
    ok = run_nq_preflight_checks(
        broker_type=broker_type,
        skip_tws=bool(args.skip_tws),
        skip_kis=bool(args.skip_kis),
        host=getattr(args, "host", None),
        port=getattr(args, "port", None),
    )
    sys.exit(0 if ok else 1)


def cmd_nq_live(args: argparse.Namespace, console: Console) -> None:
    broker_type = "mock" if args.dry_run else str(getattr(args, "broker", "mock") or "mock").strip().lower()
    if broker_type == "kis" and not args.yes:
        console.print(Panel(
            "[bold red]🚨 Safety Guard: Real KIS Overseas Futures execution requires '--yes' (or use default '--broker mock').[/bold red]",
            title="Live Trading Refused", border_style="red",
        ))
        sys.exit(1)
    if broker_type == "ibkr" and int(args.port) != 7497 and not args.yes:
        console.print(Panel(
            f"[bold red]🚨 Safety Guard: IBKR live execution on port {args.port} requires '--yes' (use '--port 7497' for IBKR Paper or default '--broker mock').[/bold red]",
            title="Live Trading Refused", border_style="red",
        ))
        sys.exit(1)
    from v4.nq.factory import run_nq_live_async
    asyncio.run(run_nq_live_async(
        broker_type=broker_type,
        dry_run=(broker_type == "mock"),
        mnq_only=bool(args.mnq_only),
        moc_variant=str(args.moc_mode),
        capital=float(args.capital),
        host=str(args.host),
        port=int(args.port),
        profile=str(getattr(args, "profile", "dual_core")),
        risk_scale=float(getattr(args, "risk_scale", 1.0)),
    ))
