"""Spot Backtest Orchestrator & Strategy Builder (`v4/app/cli_spot.py`)."""
from __future__ import annotations

import argparse
import asyncio
from datetime import time
from pathlib import Path
from typing import Any, List, Optional, Tuple

from rich.console import Console

from v4.adapters.common.audit import JsonlAuditSink
from v4.adapters.sim.spot import (
    CurrentDayStore,
    SimClock,
    SimSpotBrokerAdapter,
    SimSpotConditionSearchAdapter,
    SimSpotMarketDataAdapter,
    SimSpotRealtimeFeed,
    SimSpotScreenerAdapter,
    list_trading_dates,
    parse_date_arg,
    resolve_data_dir,
)
from v4.app.bootstrap import discover_plugins
from v4.app.reporting import PerformanceSummary, calculate_performance
from v4.app.trade_reporting import render_dual_report, render_init_banner, render_single_report
from v4.core.assets import Currency
from v4.core.models import ExecutionMode
from v4.core.ports import DailyRiskGuard, IAuditSink, IBrokerPort, NullAuditSink
from v4.core.registry import BrokerRegistry, FeedRegistry, StrategyRegistry
from v4.engines.spot import CompositeSpotStrategy, ScopedBrokerAdapter, SpotPortfolioCoordinator, SpotTradingRunner


def _make_risk_guard(strat: CompositeSpotStrategy, max_daily_loss: Optional[float] = None) -> DailyRiskGuard:
    if strat.allow_overnight:
        return DailyRiskGuard(
            currency=Currency.KRW,
            max_daily_loss=float(max_daily_loss or strat.total_capital),
            max_consecutive_losses=999,
        )
    return DailyRiskGuard(
        currency=Currency.KRW,
        max_daily_loss=float(max_daily_loss or 500_000.0),
        max_consecutive_losses=2,
    )


def resolve_spot_strategy_name(args: Optional[argparse.Namespace] = None) -> str:
    if args is None:
        return "all_weather"
    explicit = getattr(args, "strategy", None)
    if explicit:
        return str(explicit)
    sc = str(getattr(args, "scanner", "all_weather") or "all_weather")
    en = str(getattr(args, "entry", sc) or sc)
    ex = str(getattr(args, "exit", sc) or sc)
    if sc == en == ex:
        return sc
    return f"{sc}+{en}+{ex}"


def build_spot_strategies(args: argparse.Namespace, execution_mode: ExecutionMode = "pessimistic") -> List[CompositeSpotStrategy]:
    discover_plugins()
    name = resolve_spot_strategy_name(args)
    if name not in ("all_weather", "kr_all_weather", "anchor_overnight", "kr_anchor_overnight", "combined"):
        raise ValueError(f"Unsupported composite strategy profile {name!r}; register a strategy in StrategyRegistry.")
    raw = StrategyRegistry.create(
        name,
        execution_mode=execution_mode,
        capital=float(getattr(args, "capital", 10_000_000.0)),
        slots=getattr(args, "slots", None),
        dynamic=bool(getattr(args, "dynamic", True)),
        strict_v3_parity=bool(getattr(args, "strict_v3_parity", False)),
        min_gap=getattr(args, "min_gap", None),
        max_gap=getattr(args, "max_gap", None),
        max_mae=getattr(args, "max_mae", None),
    )
    bps = list(raw) if isinstance(raw, (list, tuple)) else [raw]
    return [CompositeSpotStrategy.from_blueprint(bp) for bp in bps]


def build_v4_coordinator(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
    data_dir: str,
    day_store: CurrentDayStore,
    market_data: SimSpotMarketDataAdapter,
    audit_sink: Optional[IAuditSink] = None,
    shared_screener: Optional[SimSpotScreenerAdapter] = None,
) -> Tuple[SpotPortfolioCoordinator, SimSpotRealtimeFeed, IBrokerPort]:
    discover_plugins()
    capital = float(getattr(args, "capital", 10_000_000.0))
    strict_parity = bool(getattr(args, "strict_v3_parity", False))
    strategies = build_spot_strategies(args, execution_mode)
    clock = SimClock()
    broker: SimSpotBrokerAdapter = BrokerRegistry.create(
        "sim_spot", initial_capital=capital, execution_mode=execution_mode
    )

    aw = next((s for s in strategies if not s.allow_overnight), strategies[0])
    cond = SimSpotConditionSearchAdapter(
        market_data=market_data,
        execution_mode=execution_mode,
        min_gap_pct=getattr(aw.scanner, "min_gap_pct", 0.0),
        max_gap_pct=getattr(aw.scanner, "max_gap_pct", 0.06),
        max_mae_pct=getattr(aw.scanner, "max_mae_pct", -0.012),
        min_surge_pct=getattr(aw.scanner, "min_body_pct", 0.035),
        data_dir=data_dir,
        day_store=day_store,
        optimistic_prior_mae=not strict_parity,
    )
    has_overnight = any(s.allow_overnight for s in strategies)
    has_intraday = any(not s.allow_overnight for s in strategies)
    screener = (
        shared_screener or SimSpotScreenerAdapter(day_store, market_data, data_dir=data_dir)
        if has_overnight
        else None
    )

    coord_ref: List[SpotPortfolioCoordinator] = []
    feed: SimSpotRealtimeFeed = FeedRegistry.create(
        "sim_spot",
        data_dir=data_dir,
        start_date=getattr(args, "start", None),
        end_date=getattr(args, "end", None),
        condition_emulator=cond if has_intraday else None,
        day_store=day_store,
        protected_symbols_fn=lambda: coord_ref[0].protected_symbols() if coord_ref else set(),
        should_continue_day_fn=lambda dt: coord_ref[0].should_continue_day(dt) if coord_ref else True,
        scan_cutoff_time=time(9, 20),
        shift_scan_cutoff=not strict_parity,
        enable_premarket=any(s.enable_premarket for s in strategies),
        preserve_protected_across_days=has_overnight,
        close_price_fallback_fn=market_data.get_daily_close if has_overnight else None,
    )

    runners = [
        SpotTradingRunner(
            strategy=strat,
            clock=clock,
            market_data=market_data,
            condition_search=cond,
            feed=feed,
            broker=broker if len(strategies) == 1 else ScopedBrokerAdapter(broker, strategy_id=strat.strategy_id, drive_mtm=(idx == 0), default_owner=(idx == 0), owns_lifecycle=(idx == 0)),
            risk_guard=_make_risk_guard(strat),
            execution_mode=execution_mode,
            audit_sink=audit_sink,
            screener=screener if strat.allow_overnight else None,
        )
        for idx, strat in enumerate(strategies)
    ]
    coord = SpotPortfolioCoordinator(feed=feed, broker=broker, runners=runners)
    coord_ref.append(coord)
    return coord, feed, broker


async def run_v4_backtest_async(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
    data_dir: str,
    day_store: Optional[CurrentDayStore] = None,
    market_data: Optional[SimSpotMarketDataAdapter] = None,
    audit_sink: Optional[IAuditSink] = None,
) -> PerformanceSummary:
    capital = float(getattr(args, "capital", 10_000_000.0))
    store = day_store or CurrentDayStore()
    mdata = market_data or SimSpotMarketDataAdapter(
        data_dir=data_dir, start_date=getattr(args, "start", None), end_date=getattr(args, "end", None),
        day_store=store, use_krx_regular_close=bool(getattr(args, "use_krx_regular_close", True)),
    )
    coord, _, _ = build_v4_coordinator(args, execution_mode, data_dir, store, mdata, audit_sink=audit_sink)
    trades = await coord.run(start_date=parse_date_arg(getattr(args, "start", None)), end_date=parse_date_arg(getattr(args, "end", None)))
    return calculate_performance(trades, initial_capital=capital, currency=Currency.KRW)


async def run_v4_dual_backtest_async(
    args: argparse.Namespace, data_dir: str, day_store: CurrentDayStore, market_data: SimSpotMarketDataAdapter,
    pess_audit_sink: Optional[IAuditSink] = None, opti_audit_sink: Optional[IAuditSink] = None,
) -> tuple[PerformanceSummary, PerformanceSummary]:
    capital = float(getattr(args, "capital", 10_000_000.0))
    dates = list_trading_dates(data_dir, parse_date_arg(getattr(args, "start", None)), parse_date_arg(getattr(args, "end", None)))
    shared_screener = SimSpotScreenerAdapter(day_store, market_data, data_dir=data_dir)
    p_coord, p_feed, p_broker = build_v4_coordinator(args, "pessimistic", data_dir, day_store, market_data, audit_sink=pess_audit_sink, shared_screener=shared_screener)
    o_coord, o_feed, o_broker = build_v4_coordinator(args, "optimistic", data_dir, day_store, market_data, audit_sink=opti_audit_sink, shared_screener=shared_screener)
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
        calculate_performance(p_broker.get_completed_trades(), initial_capital=capital, currency=Currency.KRW),
        calculate_performance(o_broker.get_completed_trades(), initial_capital=capital, currency=Currency.KRW),
    )


def run_v4_backtest(
    args: argparse.Namespace, execution_mode: ExecutionMode, data_dir: str,
    day_store: Optional[CurrentDayStore] = None, market_data: Optional[SimSpotMarketDataAdapter] = None, audit_sink: Optional[IAuditSink] = None,
) -> PerformanceSummary:
    return asyncio.run(run_v4_backtest_async(args, execution_mode, data_dir, day_store=day_store, market_data=market_data, audit_sink=audit_sink))


def cmd_v4_backtest(args: argparse.Namespace, console: Optional[Console] = None) -> None:
    out = console or Console()
    data_dir = resolve_data_dir(getattr(args, "data_dir", None))
    capital = float(getattr(args, "capital", 10_000_000.0))
    strat_name = resolve_spot_strategy_name(args)
    render_init_banner(out, args, data_dir, capital, strat_name, currency=Currency.KRW)
    store = CurrentDayStore()
    mdata = SimSpotMarketDataAdapter(data_dir=data_dir, start_date=getattr(args, "start", None), end_date=getattr(args, "end", None), day_store=store, use_krx_regular_close=bool(getattr(args, "use_krx_regular_close", True)))
    tag = f"{getattr(args, 'start', 'all')}_{getattr(args, 'end', 'all')}".replace("-", "")
    use_audit = bool(getattr(args, "audit_log", False))

    def _sink(suffix: str) -> IAuditSink:
        return JsonlAuditSink(Path("logs") / f"v4_audit_backtest_{tag}_{suffix}.jsonl") if use_audit else NullAuditSink()

    if args.mode in ("pessimistic", "optimistic"):
        summary = asyncio.run(run_v4_backtest_async(args, args.mode, data_dir, day_store=store, market_data=mdata, audit_sink=_sink(args.mode)))
        render_single_report(out, args, summary, strat_name, capital=capital)
    else:
        pess, opti = asyncio.run(run_v4_dual_backtest_async(args, data_dir, store, mdata, pess_audit_sink=_sink("pessimistic"), opti_audit_sink=_sink("optimistic")))
        render_dual_report(out, args, pess, opti, strat_name, capital)
