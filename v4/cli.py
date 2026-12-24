"""
Unified CLI Backtest Orchestrator & Coordinator Builder for Korea Market v4.
Runs the selected strategies through a shared portfolio coordinator.
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import time
from pathlib import Path

from rich.console import Console

from config.settings import settings
from v4.adapters.backtest import (
    BacktestBrokerAdapter,
    BacktestClock,
    BacktestConditionSearchAdapter,
    BacktestMarketDataAdapter,
    BacktestScreenerAdapter,
    CurrentDayStore,
    list_trading_dates,
    parse_date_arg,
    resolve_data_dir,
)
from v4.adapters.backtest.tick_feed import BacktestTickFeed
from v4.audit_sink import JsonlAuditSink, NullAuditSink
from v4.interfaces import IAuditSink, IBrokerPort
from v4.models import ExecutionMode
from v4.portfolio_coordinator import PortfolioCoordinator, ScopedBrokerAdapter
from v4.reporting.metrics import PerformanceSummary, calculate_performance
from v4.risk import DailyRiskGuard
from v4.runner import UnifiedTradingRunner
from v4.strategy.factory import build_v4_strategies


def build_v4_coordinator(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
    data_dir: str,
    day_store: CurrentDayStore,
    market_data: BacktestMarketDataAdapter,
    audit_sink: IAuditSink | None = None,
    shared_screener: BacktestScreenerAdapter | None = None,
) -> tuple[PortfolioCoordinator, BacktestTickFeed, IBrokerPort]:
    """Wires N >= 1 strategies onto a shared feed, broker, and `PortfolioCoordinator`."""
    capital = float(getattr(args, "capital", 10_000_000.0))
    strategies = build_v4_strategies(args, execution_mode)
    if getattr(args, "feed", "tick") != "tick":
        raise ValueError("Only synthetic tick replay is supported")
    clock = BacktestClock()
    broker = BacktestBrokerAdapter(
        initial_capital=capital, execution_mode=execution_mode, touch_limit_fills=True
    )

    def _uses_screener(strat: object) -> bool:
        return bool(
            getattr(strat, "uses_screener", False)
            or getattr(strat, "allow_overnight", False)
            or getattr(getattr(strat, "scanner", None), "uses_screener", False)
        )

    has_intraday_cond = any(
        not getattr(s, "allow_overnight", False) and not _uses_screener(s) for s in strategies
    )
    has_screener = any(_uses_screener(s) for s in strategies)
    has_overnight = any(s.allow_overnight for s in strategies)
    cond = BacktestConditionSearchAdapter(
        completed_minutes_only=True,
        market_data=market_data,
        execution_mode=execution_mode,
        data_dir=data_dir,
        day_store=day_store,
        top_turnover_n=15 if has_intraday_cond else None,
    )
    screener = (
        shared_screener or BacktestScreenerAdapter(day_store, market_data, data_dir=data_dir)
        if has_screener
        else None
    )

    preopen_times = [
        s.scanner.start_time for s in strategies if s.scanner.start_time < time(9, 0)
    ]
    coord_ref: list[PortfolioCoordinator] = []
    feed = BacktestTickFeed(
        data_dir=data_dir,
        start_date=getattr(args, "start", None),
        end_date=getattr(args, "end", None),
        condition_emulator=cond if has_intraday_cond else None,
        day_store=day_store,
        protected_symbols_fn=lambda: coord_ref[0].protected_symbols() if coord_ref else set(),
        should_continue_day_fn=lambda dt: (
            coord_ref[0].should_continue_day(dt) if coord_ref else True
        ),
        scan_cutoff_time=time(14, 25) if has_intraday_cond else time(9, 20),
        enable_premarket=any(s.enable_premarket for s in strategies),
        preserve_protected_across_days=has_overnight,
        close_price_fallback_fn=None,
        preopen_scan_time=min(preopen_times) if preopen_times else None,
        execution_mode=execution_mode,
    )

    runners = [
        UnifiedTradingRunner(
            strategy=strat,
            clock=clock,
            market_data=market_data,
            condition_search=cond,
            feed=feed,
            broker=broker
            if len(strategies) == 1
            else ScopedBrokerAdapter(broker, strategy_id=strat.strategy_id, drive_mtm=(idx == 0)),
            risk_guard=DailyRiskGuard.for_strategy(strat),
            execution_mode=execution_mode,
            audit_sink=audit_sink,
            screener=screener if _uses_screener(strat) else None,
            is_live_tick_driven=True,
        )
        for idx, strat in enumerate(strategies)
    ]
    coord = PortfolioCoordinator(feed=feed, broker=broker, runners=runners, fail_fast=True)
    coord_ref.append(coord)
    return coord, feed, broker


async def run_v4_backtest_async(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
    data_dir: str,
    day_store: CurrentDayStore | None = None,
    market_data: BacktestMarketDataAdapter | None = None,
    audit_sink: IAuditSink | None = None,
) -> PerformanceSummary:
    """Executes one deterministic async backtest pass."""
    capital = float(getattr(args, "capital", 10_000_000.0))
    store = day_store or CurrentDayStore()
    mdata = market_data or BacktestMarketDataAdapter(
        data_dir=data_dir,
        start_date=getattr(args, "start", None),
        end_date=getattr(args, "end", None),
        day_store=store,
        use_krx_regular_close=bool(getattr(args, "use_krx_regular_close", True)),
    )
    coord, _, _ = build_v4_coordinator(
        args, execution_mode, data_dir, store, mdata, audit_sink=audit_sink
    )
    trades = await coord.run(
        start_date=parse_date_arg(getattr(args, "start", None)),
        end_date=parse_date_arg(getattr(args, "end", None)),
    )
    return calculate_performance(trades, initial_capital=capital)


async def run_v4_dual_backtest_async(
    args: argparse.Namespace,
    data_dir: str,
    day_store: CurrentDayStore,
    market_data: BacktestMarketDataAdapter,
    pess_audit_sink: IAuditSink | None = None,
    opti_audit_sink: IAuditSink | None = None,
) -> tuple[PerformanceSummary, PerformanceSummary]:
    """Executes 1-pass day-by-day dual-bounds backtest sharing each day's `DayBarIndex`."""
    capital = float(getattr(args, "capital", 10_000_000.0))
    dates = list_trading_dates(
        data_dir,
        parse_date_arg(getattr(args, "start", None)),
        parse_date_arg(getattr(args, "end", None)),
    )
    shared_screener = BacktestScreenerAdapter(day_store, market_data, data_dir=data_dir)

    p_coord, p_feed, p_broker = build_v4_coordinator(
        args,
        "pessimistic",
        data_dir,
        day_store,
        market_data,
        audit_sink=pess_audit_sink,
        shared_screener=shared_screener,
    )
    o_coord, o_feed, o_broker = build_v4_coordinator(
        args,
        "optimistic",
        data_dir,
        day_store,
        market_data,
        audit_sink=opti_audit_sink,
        shared_screener=shared_screener,
    )

    await p_feed.start()
    await o_feed.start()
    try:
        for d in dates:
            async for ev in p_feed.stream_events(start_date=d, end_date=d):
                await p_coord.dispatch_event(ev)
            async for ev in o_feed.stream_events(start_date=d, end_date=d):
                await o_coord.dispatch_event(ev)
        await p_coord.finish_all()
        await o_coord.finish_all()
    finally:
        await p_feed.stop()
        await o_feed.stop()

    return (
        calculate_performance(p_broker.get_completed_trades(), initial_capital=capital),
        calculate_performance(o_broker.get_completed_trades(), initial_capital=capital),
    )


def run_v4_backtest(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
    data_dir: str,
    day_store: CurrentDayStore | None = None,
    market_data: BacktestMarketDataAdapter | None = None,
    audit_sink: IAuditSink | None = None,
) -> PerformanceSummary:
    return asyncio.run(
        run_v4_backtest_async(
            args,
            execution_mode=execution_mode,
            data_dir=data_dir,
            day_store=day_store,
            market_data=market_data,
            audit_sink=audit_sink,
        )
    )


def cmd_v4_backtest(args: argparse.Namespace, console: Console | None = None) -> None:
    """Runs unified v4 backtest (pessimistic | optimistic | dual) with Rich & CSV output."""
    out = console or Console()
    data_dir = resolve_data_dir(getattr(args, "data_dir", None))
    capital = float(getattr(args, "capital", 10_000_000.0))
    from v4.cli_report import render_dual_report, render_init_banner, render_single_report

    render_init_banner(out, args, data_dir, capital)
    shared_store = CurrentDayStore()
    shared_market_data = BacktestMarketDataAdapter(
        data_dir=data_dir,
        start_date=getattr(args, "start", None),
        end_date=getattr(args, "end", None),
        day_store=shared_store,
        use_krx_regular_close=bool(getattr(args, "use_krx_regular_close", True)),
    )
    tag = f"{getattr(args, 'start', 'all')}_{getattr(args, 'end', 'all')}".replace("-", "")
    use_audit = bool(getattr(args, "audit_log", False))

    def _make_sink(suffix: str) -> IAuditSink:
        if not use_audit:
            return NullAuditSink()
        return JsonlAuditSink(Path(settings.logs_dir) / f"v4_audit_backtest_{tag}_{suffix}.jsonl")

    if args.mode in ("pessimistic", "optimistic"):
        sink = _make_sink(args.mode)
        try:
            summary = run_v4_backtest(
                args, args.mode, data_dir, shared_store, shared_market_data, audit_sink=sink
            )
            render_single_report(out, args, summary)
        finally:
            sink.close()
        return

    p_sink, o_sink = _make_sink("pessimistic"), _make_sink("optimistic")
    try:
        pess, opti = asyncio.run(
            run_v4_dual_backtest_async(
                args,
                data_dir,
                shared_store,
                shared_market_data,
                pess_audit_sink=p_sink,
                opti_audit_sink=o_sink,
            )
        )
        render_dual_report(out, args, pess, opti, capital)
    finally:
        p_sink.close()
        o_sink.close()
