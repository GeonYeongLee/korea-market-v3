"""Live Spot Execution Orchestrator over Plugged `AccountProfile` & Registries (`v4/app/live_spot.py`)."""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from datetime import datetime, time, timedelta
from typing import List, Optional

from rich.console import Console
from rich.panel import Panel

from v4.adapters.common.audit import JsonlAuditSink
from v4.adapters.common.store import JsonPositionStore
from v4.adapters.kis import KisRestClient, KisTelemetry
from v4.adapters.kis.kr_spot import (
    KisKrSpotBroker,
    KisKrSpotClient,
    KisKrSpotConditionSearchAdapter,
    KisKrSpotFeed,
    KisKrSpotMarketDataAdapter,
    KisKrSpotScreenerAdapter,
    KisLiveClock,
)
from v4.app.bootstrap import acquire_runtime_locks, discover_plugins, resolve_account_profile
from v4.app.cli_spot import build_spot_strategies, resolve_spot_strategy_name
from v4.app.logging import configure_account_logging
from v4.app.plugins import SpotEnginePlugin
from v4.core.assets import Currency
from v4.core.models import SessionSchedule
from v4.core.ports import DailyRiskGuard
from v4.core.registry import BrokerRegistry, FeedRegistry
from v4.engines.spot import CompositeSpotStrategy, ScopedBrokerAdapter, SpotPortfolioCoordinator, SpotTradingRunner

logger = logging.getLogger("korea_market.v4.app.live_spot")


async def _wait_until_preopen(clock: KisLiveClock, target_open_time: time, out: Console) -> None:
    now_dt = clock.now()
    open_dt = datetime.combine(now_dt.date(), target_open_time, tzinfo=now_dt.tzinfo)
    wake_dt = open_dt - timedelta(minutes=5)
    if now_dt >= wake_dt:
        return
    wait_sec = (wake_dt - now_dt).total_seconds()
    out.print(f"[cyan]⏳ Waiting {wait_sec:.0f}s until pre-open ({wake_dt.strftime('%H:%M:%S')})...[/cyan]")
    while (rem := (wake_dt - clock.now()).total_seconds()) > 0.0:
        await clock.sleep(min(rem, 5.0))


def _resolve_wake_target_time(
    strategies: List[CompositeSpotStrategy], broker: KisKrSpotBroker, session: SessionSchedule, market_data: KisKrSpotMarketDataAdapter,
) -> time:
    pm_sids = {s.strategy_id for s in strategies if s.enable_premarket}
    if session.market_open_time != time(9, 0) or not pm_sids:
        return session.market_open_time
    for sym, pos in broker.get_positions().items():
        if pos and pos.quantity > 0 and pos.strategy_id in pm_sids:
            is_nxt = pos.metadata.get("is_nxt_eligible")
            if is_nxt is None:
                is_nxt = market_data.venue.is_nxt(sym)
                pos.metadata["is_nxt_eligible"] = is_nxt
            if is_nxt:
                return time(8, 0)
    return session.market_open_time


async def run_v4_live_async(args: argparse.Namespace, console: Optional[Console] = None) -> None:
    out = console or Console()
    discover_plugins()
    profile = resolve_account_profile(args, default_env="real", default_broker="kis_kr_spot")
    configure_account_logging(profile)
    telemetry = KisTelemetry(profile.log_dir)
    rest = KisRestClient(profile, telemetry=telemetry)
    spot_client = KisKrSpotClient(rest)
    clock = KisLiveClock()
    capital = float(getattr(args, "capital", 10_000_000.0))
    poll_interval = max(0.0, float(getattr(args, "poll_interval", 0.0) or 0.0))

    strategies = build_spot_strategies(args, execution_mode="pessimistic")
    profile_name = resolve_spot_strategy_name(args)
    market_data = KisKrSpotMarketDataAdapter()
    spot_client.venue = market_data.venue
    condition_search = KisKrSpotConditionSearchAdapter(spot_client, venue=market_data.venue)
    has_overnight = any(s.allow_overnight for s in strategies)
    screener = KisKrSpotScreenerAdapter(spot_client, market_data, venue=market_data.venue) if has_overnight else None
    pos_store = JsonPositionStore(profile.ledger_path, default_tz=clock.now().tzinfo)

    with acquire_runtime_locks(profile):
        broker: KisKrSpotBroker = BrokerRegistry.create(
            "kis_kr_spot", profile, client=spot_client, clock=clock, initial_capital=capital,
            venue=market_data.venue, position_store=pos_store,
        )
        ok, msg = await broker.check_connectivity()
        if not ok:
            raise RuntimeError(f"Live broker connectivity check failed ({profile.account_id}): {msg}")
        await broker.sync_open_orders()

        now_dt = clock.now()
        session = await market_data.get_session_schedule(now_dt.date())
        condition_search.set_market_open_time(session.market_open_time)
        wake_t = _resolve_wake_target_time(strategies, broker, session, market_data)

        feed: KisKrSpotFeed = FeedRegistry.create(
            "kis_kr_spot", profile, token_mgr=rest.token_mgr, broker=broker, clock=clock,
            condition_search=condition_search, telemetry=telemetry, venue=market_data.venue,
            market_open_time=session.market_open_time, market_close_time=session.market_close_time,
            session_end_time=time(15, 31) if has_overnight else None, poll_interval_sec=poll_interval,
        )
        out.print(Panel(
            f"[bold cyan]KIS Spot LIVE ({profile.account_id} / {profile.env})[/bold cyan]\n"
            f"• Profile   : [yellow]{profile_name}[/yellow] | Open: [white]{session.market_open_time:%H:%M}[/white]\n"
            f"• Equity    : [white]{broker.get_balance().total_equity:,.0f} KRW[/white] | Carried: [cyan]{len(broker.get_positions())}[/cyan]",
            title="[bold red]🔴 LIVE EXECUTION[/bold red]", expand=False,
        ))
        if getattr(args, "dry_run", False):
            out.print("[green]✅ Dry-run complete: account reconciled without entering live event loop.[/green]")
            return
        if not getattr(args, "nowait", False):
            await _wait_until_preopen(clock, wake_t, out)

        audit_sink = JsonlAuditSink(profile.log_dir / f"v4_live_audit_{now_dt:%Y%m%d}.jsonl")
        runners = [
            SpotTradingRunner(
                strategy=strat, clock=clock, market_data=market_data, condition_search=condition_search,
                feed=feed,
                broker=ScopedBrokerAdapter(broker, strategy_id=strat.strategy_id, position_store=pos_store, drive_mtm=(idx == 0), default_owner=(idx == 0), owns_lifecycle=(idx == 0)),
                risk_guard=DailyRiskGuard(currency=Currency.KRW, max_daily_loss=float(strat.total_capital if strat.allow_overnight else 500_000.0), max_consecutive_losses=999 if strat.allow_overnight else 2),
                execution_mode="pessimistic", is_live_tick_driven=True, audit_sink=audit_sink,
                condition_poll_interval_sec=None if strat.allow_overnight else max(poll_interval, condition_search.compute_min_cycle_sec(2)),
                screener=screener if strat.allow_overnight else None, position_store=pos_store,
                close_on_end=not strat.allow_overnight,
            )
            for idx, strat in enumerate(strategies)
        ]
        plugin = SpotEnginePlugin(SpotPortfolioCoordinator(feed=feed, broker=broker, runners=runners), root_broker=broker)
        try:
            trades = await plugin.start()
            out.print(f"[bold green]Session completed: {len(trades)} trades executed.[/bold green]")
        finally:
            audit_sink.close()
            telemetry.close()


def cmd_v4_live(args: argparse.Namespace, console: Optional[Console] = None) -> None:
    out = console or Console()
    if not getattr(args, "yes", False):
        out.print(Panel(
            "[bold red]🚨 Safety Guard: Live real cash trading requires the '--yes' confirmation flag.[/bold red]\n"
            "Execution aborted to prevent accidental real-money orders.\n\n"
            "To confirm live real trading, run:\n"
            "  [bold yellow]python main.py live --yes[/bold yellow]",
            title="[bold red]Live Trading Refused[/bold red]",
            border_style="red",
        ))
        sys.exit(1)
    try:
        asyncio.run(run_v4_live_async(args, console=console))
    except KeyboardInterrupt:
        (console or Console()).print("\n[yellow]Interrupted by user.[/yellow]")
        sys.exit(0)
