"""Futures CLI: backtest (fast/event), audit, live, preflight (`v4/app/cli_futures.py`)."""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from rich.console import Console

from v4.app.bootstrap import acquire_runtime_locks, discover_plugins, resolve_account_profile
from v4.app.plugins import FuturesEnginePlugin
from v4.core.assets import FuturesContractSpec
from v4.core.registry import BrokerRegistry, FeedRegistry, StrategyRegistry
from v4.engines.futures.fast_backtester import run_nq_backtest
from v4.engines.futures.reporting import export_nq_trades_csv, render_nq_report
from v4.engines.futures.runner import FuturesTradingRunner


def _build_strategy(args: argparse.Namespace):
    discover_plugins()
    from v4.strategies.futures.nq_quad_alpha.config import NqQuadConfig

    cfg = NqQuadConfig.from_profile(
        str(getattr(args, "profile", "dual_core") or "dual_core"),
        risk_scale=float(getattr(args, "risk_scale", 1.0) or 1.0),
        initial_capital=float(getattr(args, "capital", 50_000.0) or 50_000.0),
        mnq_only=bool(getattr(args, "mnq_only", False)),
        moc_variant=str(getattr(args, "moc_mode", "open_and_1430") or "open_and_1430"),
    )
    strat = StrategyRegistry.create("nq_quad_alpha", config=cfg)
    return cfg, strat


def _export_event_csv(trades, path: str) -> None:
    import csv as _csv

    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("w", newline="", encoding="utf-8-sig") as f:
        w = _csv.writer(f)
        w.writerow(["symbol", "entry_dt", "exit_dt", "entry_price", "exit_price", "quantity", "net_pnl", "exit_reason"])
        for t in trades:
            w.writerow([t.symbol, t.entry_dt.isoformat() if t.entry_dt else "", t.exit_dt.isoformat() if t.exit_dt else "", t.entry_price, t.exit_price, t.quantity, t.net_pnl, t.exit_reason])


def cmd_nq_backtest(args: argparse.Namespace, console: Console | None = None) -> None:
    out = console or Console()
    discover_plugins()
    cfg, strat = _build_strategy(args)
    engine = str(getattr(args, "engine", "fast") or "fast").strip().lower()
    from v4.adapters.sim.futures.data_loader import load_nq_parquet_bars

    df = load_nq_parquet_bars(
        start_year=getattr(args, "start_year", None),
        end_year=getattr(args, "end_year", None),
        data_dir=getattr(args, "data_dir", None),
    )
    if engine == "event":
        from v4.adapters.sim.futures import ParquetReplayFeed, SimFuturesBrokerAdapter

        feed = ParquetReplayFeed(df=df, symbol_root="NQ", warmup_bars_count=200)
        broker = SimFuturesBrokerAdapter(initial_capital=cfg.initial_capital, contract_spec=FuturesContractSpec())
        runner = FuturesTradingRunner(feed=feed, broker=broker, strategy=strat)
        trades = asyncio.run(runner.run())
        total = float(sum(float(getattr(t, "net_pnl", 0.0) or 0.0) for t in trades))
        out.print(f"[bold cyan]NQ event backtest[/bold cyan] trades={len(trades)} net_pnl=${total:+,.2f}")
        export_path = getattr(args, "export_csv", None)
        if export_path:
            _export_event_csv(trades, str(export_path))
        return
    mode = str(getattr(args, "mode", "dual") or "dual")
    if mode == "dual":
        pess = run_nq_backtest(df, config=cfg, execution_mode="pessimistic", strategy=strat)
        opti = run_nq_backtest(df, config=cfg, execution_mode="optimistic", strategy=strat)
        render_nq_report(pess, opti=opti, initial_capital=cfg.initial_capital, console=out)
        primary = pess
    else:
        primary = run_nq_backtest(df, config=cfg, execution_mode=mode, strategy=strat)  # type: ignore[arg-type]
        render_nq_report(primary, opti=None, initial_capital=cfg.initial_capital, console=out)
    export_path = getattr(args, "export_csv", None)
    if export_path:
        export_nq_trades_csv(primary.trades, str(export_path))


def cmd_nq_audit(console: Console | None = None) -> None:
    out = console or Console()
    discover_plugins()
    from audit.nq_verifier import NqContractAuditor

    report = NqContractAuditor().audit()
    out.print(report.render_table())
    sys.exit(0 if report.passed else 1)


def cmd_nq_check_live(args: argparse.Namespace) -> None:
    from v4.app.preflight import run_futures_preflight

    ok = run_futures_preflight(args)


def cmd_nq_live(args: argparse.Namespace, console: Console | None = None) -> None:
    out = console or Console()
    discover_plugins()
    broker_type = str(getattr(args, "broker", None) or "mock").strip().lower()
    if getattr(args, "dry_run", False):
        broker_type = "mock"
    eff_port = int(getattr(args, "port", 0) or 0)
    is_ibkr_live = broker_type == "ibkr" and eff_port in (7496, 4001)
    if (broker_type == "kis" or is_ibkr_live) and not getattr(args, "yes", False):
        out.print("[red]Live futures execution requires --yes confirmation.[/red]")
        sys.exit(1)
    is_sim = broker_type == "mock"
    profile = resolve_account_profile(
        args, default_env="paper" if not is_sim else "sim",
        default_broker="ibkr_us_futures" if broker_type == "ibkr" else ("kis_us_futures" if broker_type == "kis" else "sim_futures"),
    )
    cfg, strat = _build_strategy(args)
    spec = FuturesContractSpec()
    roots = (spec.primary_root, spec.micro_root) if spec.micro_root else (spec.primary_root,)
    with acquire_runtime_locks(profile):
        if broker_type == "mock":
            import pandas as pd

            from v4.adapters.sim.futures import ParquetReplayFeed, SimFuturesBrokerAdapter

            empty = pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
            empty.index = pd.DatetimeIndex([], tz="US/Eastern")
            feed = ParquetReplayFeed(df=empty, symbol_root=spec.primary_root)
            broker = SimFuturesBrokerAdapter(profile, initial_capital=cfg.initial_capital, contract_spec=spec)
        elif broker_type == "ibkr":
            broker = BrokerRegistry.create(
                "ibkr_us_futures", profile,
                initial_capital=cfg.initial_capital, contract_spec=spec,
            )
            feed = FeedRegistry.create("ibkr_us_futures", profile, symbol_roots=roots)
        elif broker_type == "kis":
            broker = BrokerRegistry.create("kis_us_futures", profile, initial_capital=cfg.initial_capital, contract_spec=spec)
            feed = FeedRegistry.create("ibkr_us_futures", profile, symbol_roots=roots)
        else:
            raise ValueError(f"Unsupported futures broker: {broker_type!r}")
        runner = FuturesTradingRunner(feed=feed, broker=broker, strategy=strat, spec=spec)
        plugin = FuturesEnginePlugin(runner)
        summary = asyncio.run(plugin.run())
        out.print(f"[bold cyan]Futures live session done[/bold cyan] trades={summary.trade_count} net_pnl=${summary.total_net_pnl:+,.2f}")
