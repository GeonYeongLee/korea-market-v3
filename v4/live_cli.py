"""
REAL-Live CLI Orchestrator for Korea Market v4.
Supports `anchor_overnight`, `day2_gapdown`, and `combined` execution with
durable overnight position persistence (`JsonPositionStore`), 07:55/08:55 smart pre-open
wake, and 15:31 closing-auction settlement window.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.panel import Panel

from config.settings import settings
from core.rest_client import KISRestClient
from core.telemetry import telemetry
from v4.adapters.kis import (
    KisConditionSearchAdapter,
    KisLiveBrokerAdapter,
    KisLiveClock,
    KisMarketDataAdapter,
    KisRealtimeFeed,
    KisScreenerAdapter,
    ThrottledConditionSearchAdapter,
)
from v4.audit_sink import JsonlAuditSink
from v4.interfaces import (
    IBrokerPort,
    IClock,
    IConditionSearchPort,
    IMarketDataPort,
    IPositionStore,
    IRealtimeFeedPort,
    IScreenerPort,
)
from v4.models import SessionSchedule
from v4.portfolio_coordinator import PortfolioCoordinator, ScopedBrokerAdapter
from v4.position_store import JsonPositionStore
from v4.risk import DailyRiskGuard
from v4.runner import UnifiedTradingRunner
from v4.strategy.composite import CompositeStrategyV4
from v4.strategy.factory import build_v4_strategies, resolve_strategy_name

logger = logging.getLogger("korea_market.v4.live_cli")


@dataclass
class LiveAdapters:
    """Injectable bundle of live adapters consumed by `run_v4_live_async`.

    Production code builds this via `build_live_adapters`; tests may supply
    in-memory fakes instead (no network, no token bootstrap, no real sleeps).
    """

    cfg: Any
    rest_client: Any
    clock: IClock
    market_data: IMarketDataPort
    broker: IBrokerPort
    cond: IConditionSearchPort
    screener: IScreenerPort | None
    position_store: IPositionStore
    feed: IRealtimeFeedPort


def _strategy_uses_screener(strat: object) -> bool:
    return bool(
        getattr(strat, "uses_screener", False)
        or getattr(strat, "allow_overnight", False)
        or getattr(getattr(strat, "scanner", None), "uses_screener", False)
    )


def build_live_adapters(
    args: argparse.Namespace, strategies: list[CompositeStrategyV4]
) -> LiveAdapters:
    """Constructs the REAL KIS adapter bundle (settings, REST client, broker, feed, ...)."""
    cfg = settings.switch_env("real")
    rest_client = KISRestClient(cfg)
    clock = KisLiveClock()
    capital = float(getattr(args, "capital", 10_000_000.0))
    has_screener = any(_strategy_uses_screener(s) for s in strategies)

    market_data = KisMarketDataAdapter(rest_client=rest_client)
    broker = KisLiveBrokerAdapter(
        cfg=cfg,
        client=rest_client,
        clock=clock,
        initial_capital=capital,
        venue=market_data.venue,
    )
    intraday_strat = next((s for s in strategies if not s.allow_overnight), strategies[0])
    raw_cond = KisConditionSearchAdapter(client=rest_client, venue=market_data.venue)
    cond = ThrottledConditionSearchAdapter(
        inner=raw_cond,
        min_turnover_fn=intraday_strat.scanner.effective_min_turnover,
    )
    screener = (
        KisScreenerAdapter(client=rest_client, market_data=market_data, venue=market_data.venue)
        if has_screener
        else None
    )
    position_store = JsonPositionStore(Path(cfg.logs_dir) / "positions_ledger.json")
    feed = KisRealtimeFeed(
        cfg=cfg,
        broker=broker,
        clock=clock,
        poll_interval_sec=0.0,
        venue=market_data.venue,
    )
    return LiveAdapters(
        cfg=cfg,
        rest_client=rest_client,
        clock=clock,
        market_data=market_data,
        broker=broker,
        cond=cond,
        screener=screener,
        position_store=position_store,
        feed=feed,
    )


async def _wait_until_preopen(
    clock: IClock,
    target_open_time: time,
    out: Console,
) -> None:
    """Sleeps until 5 minutes before `target_open_time` if started early."""
    now_dt = clock.now()
    open_dt = datetime.combine(now_dt.date(), target_open_time)
    wake_dt = open_dt - timedelta(minutes=5)
    if now_dt >= wake_dt:
        return
    wait_sec = (wake_dt - now_dt).total_seconds()
    out.print(
        f"[cyan]⏳ Waiting {wait_sec:.0f}s until pre-open ({wake_dt.strftime('%H:%M:%S')})...[/cyan]"
    )
    while True:
        rem = (wake_dt - clock.now()).total_seconds()
        if rem <= 0.0:
            break
        await clock.sleep(min(rem, 5.0))


def _resolve_wake_target_time(
    strategies: list[CompositeStrategyV4],
    broker: IBrokerPort,
    session: SessionSchedule,
    market_data: IMarketDataPort,
) -> time:
    """Wakes at 08:00 (-5m -> 07:55) for premarket scanners or carried NXT premarket holdings."""
    if session.market_open_time != time(9, 0):
        return session.market_open_time
    if any(
        s.enable_premarket
        and getattr(getattr(s, "scanner", None), "start_time", time(9, 0)) < time(9, 0)
        for s in strategies
    ):
        return time(8, 0)
    pm_sids = {s.strategy_id for s in strategies if s.enable_premarket}
    if not pm_sids:
        return session.market_open_time
    venue = getattr(market_data, "venue", None)
    for sym, pos in broker.get_positions().items():
        if pos and pos.quantity > 0 and pos.strategy_id in pm_sids:
            is_nxt = pos.metadata.get("is_nxt_eligible")
            if is_nxt is None:
                if venue is None:
                    continue
                is_nxt = venue.is_nxt(sym)
                pos.metadata["is_nxt_eligible"] = is_nxt
            if is_nxt:
                return time(8, 0)
    return session.market_open_time


async def run_v4_live_async(
    args: argparse.Namespace,
    console: Console | None = None,
    *,
    adapters: LiveAdapters | None = None,
) -> None:
    """Initializes KIS v4 REAL adapters, reconciles overnight ledger, and runs strategy loop."""
    out = console or Console()
    telemetry.setup_file_logging(level=logging.INFO)
    capital = float(getattr(args, "capital", 10_000_000.0))
    poll_interval = max(0.0, float(getattr(args, "poll_interval", 0.0) or 0.0))

    strategies = build_v4_strategies(args, execution_mode="pessimistic")
    profile_name = resolve_strategy_name(args)
    has_overnight = any(s.allow_overnight for s in strategies)

    if adapters is None:
        adapters = build_live_adapters(args, strategies)
    cfg = adapters.cfg
    clock = adapters.clock
    market_data = adapters.market_data
    broker = adapters.broker
    cond = adapters.cond
    screener = adapters.screener
    position_store = adapters.position_store
    feed = adapters.feed

    open_events = await broker.sync_open_orders()
    raw_positions = broker.get_positions()
    if raw_positions is not None:
        position_store.reconcile_with_broker_positions(raw_positions)
        venue = getattr(market_data, "venue", None)
        if venue is not None:
            for sym, pos in raw_positions.items():
                if pos.metadata.get("is_nxt_eligible") is None:
                    pos.metadata["is_nxt_eligible"] = venue.is_nxt(sym)
        order_strategy_ids = getattr(broker, "_order_strategy_ids", None)
        for ev in getattr(broker, "_pending_orders", {}).values():
            pos = raw_positions.get(ev.symbol)
            if pos and pos.strategy_id and not ev.strategy_id:
                ev.strategy_id = pos.strategy_id
                if order_strategy_ids is not None:
                    order_strategy_ids[ev.order_id] = pos.strategy_id

    today = clock.now().date()
    session = await market_data.get_session_schedule(today)
    set_open_time = getattr(cond, "set_market_open_time", None)
    if callable(set_open_time):
        set_open_time(session.market_open_time)
    if hasattr(feed, "market_open_time"):
        feed.market_open_time = session.market_open_time  # type: ignore[attr-defined]
    if hasattr(feed, "market_close_time"):
        feed.market_close_time = session.market_close_time  # type: ignore[attr-defined]
    if has_overnight and hasattr(feed, "session_end_time"):
        feed.session_end_time = (  # type: ignore[attr-defined]
            datetime.combine(today, session.market_close_time) + timedelta(minutes=1)
        ).time()

    protected_syms = set(broker.get_positions().keys()) | {
        ev.symbol for ev in open_events if ev.symbol
    }
    for sym in sorted(protected_syms):
        await feed.subscribe(sym)

    compute_min_cycle = getattr(cond, "compute_min_cycle_sec", None)
    base_min_cycle = max(
        poll_interval,
        float(compute_min_cycle(1)) if callable(compute_min_cycle) else 0.0,
    )
    limiter = getattr(cond, "limiter", None)
    limiter_rate = float(getattr(limiter, "rate", 0.0) or 0.0)
    session_end = getattr(feed, "session_end_time", None) or session.market_close_time
    out.print(
        Panel(
            f"[bold cyan]Korea Market v4 Unified Live Engine[/bold cyan]\n"
            f"• Environment : [yellow]REAL[/yellow] | Strategy: [yellow]{profile_name}[/yellow]\n"
            f"• Capital     : [white]{capital:,.0f} KRW[/white] | Open Orders: [white]{len(open_events)}[/white] | Holdings: [white]{len(broker.get_positions())}[/white]\n"
            f"• Session     : [white]{session.market_open_time.strftime('%H:%M')} ~ {session_end.strftime('%H:%M')}[/white]\n"
            f"• Poll Cycle  : [white]auto >= {base_min_cycle:.2f}s (KIS {limiter_rate:.0f} TPS)[/white]",
            title="[bold green]🚀 v4 Pre-Market Sync Complete[/bold green]",
            expand=False,
        )
    )

    if getattr(args, "dry_run", False):
        out.print("[yellow]Dry-run mode active (--dry-run); skipping event loop.[/yellow]")
        return

    if not getattr(args, "nowait", False):
        wake_base = _resolve_wake_target_time(strategies, broker, session, market_data)
        await _wait_until_preopen(clock, wake_base, out)

    audit_sink = JsonlAuditSink(Path(cfg.logs_dir) / f"v4_audit_live_{today:%Y%m%d}.jsonl")
    runners = [
        UnifiedTradingRunner(
            strategy=strat,
            clock=clock,
            market_data=market_data,
            condition_search=cond,
            feed=feed,
            broker=ScopedBrokerAdapter(broker, strategy_id=strat.strategy_id, drive_mtm=(idx == 0)),
            risk_guard=DailyRiskGuard.for_strategy(strat),
            execution_mode="pessimistic",
            is_live_tick_driven=True,
            audit_sink=audit_sink,
            condition_poll_interval_sec=(
                None if _strategy_uses_screener(strat) else poll_interval
            ),
            screener=screener if _strategy_uses_screener(strat) else None,
            position_store=position_store,
            order_book=market_data,
        )
        for idx, strat in enumerate(strategies)
    ]
    unit = PortfolioCoordinator(feed=feed, broker=broker, runners=runners)

    logger.info("Starting v4 live session: profile=%s capital=%.0f", profile_name, capital)
    try:
        trades = await unit.run(start_date=today, end_date=today)
        if has_overnight:
            position_store.save(broker.get_positions())
        logger.info("v4 live session completed cleanly. Total closed trades: %d", len(trades))
        out.print(
            f"[bold green]✓ Session completed. Total closed trades: {len(trades)}[/bold green]"
        )
    finally:
        audit_sink.close()
        await feed.stop()
        telemetry.flush()


def cmd_v4_live(
    args: argparse.Namespace,
    console: Console | None = None,
) -> None:
    """Entrypoint for `python main.py live --yes` (REAL-only)."""
    out = console or Console()
    if not getattr(args, "yes", False):
        out.print(
            Panel(
                "[bold red]🚨 Safety Guard: Live real cash trading requires the '--yes' confirmation flag.[/bold red]\n"
                "Execution aborted to prevent accidental real-money orders.\n\n"
                "To confirm live real trading, run:\n"
                "  [bold yellow]python main.py live --yes[/bold yellow]",
                title="[bold red]Live Trading Refused[/bold red]",
                border_style="red",
            )
        )
        sys.exit(1)

    telemetry.setup_file_logging(level=logging.INFO)
    try:
        asyncio.run(run_v4_live_async(args, console=out))
    except KeyboardInterrupt:
        logger.info("Interrupted by user; live session stopped cleanly.")
        out.print("\n[yellow]Interrupted by user; live session stopped cleanly.[/yellow]")
    except Exception:
        logger.exception("Uncaught exception in v4 live session; exiting.")
        telemetry.flush()
        raise
