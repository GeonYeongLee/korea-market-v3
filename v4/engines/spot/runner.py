"""Asset-Agnostic Spot Trading Loop (`v4/engines/spot/runner.py`)."""
from __future__ import annotations

import asyncio
import logging
import time as pytime
from datetime import date, time
from typing import Any, Dict, List, Optional

from v4.core.models import (
    BarCloseEvent,
    ExecutionMode,
    MarketEvent,
    MinutePulseEvent,
    SymbolFeatures,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import (
    DiscoveryMode,
    IAuditSink,
    IBrokerPort,
    IClock,
    IConditionSearchPort,
    IMarketDataPort,
    IPositionStore,
    IRealtimeFeedPort,
    IRiskGuard,
    IScreenerPort,
    NullAuditSink,
)
from v4.engines.spot.candidate_gate import process_condition_candidates, resolve_venue_hint
from v4.engines.spot.composite import CompositeSpotStrategy
from v4.engines.spot.event_handlers import (
    can_poll_conditions,
    handle_bar_close,
    handle_minute_pulse,
    handle_tick,
    resolve_condition_seq,
    unsubscribe_if_idle,
)
from v4.engines.spot.order_executor import SpotOrderExecutor

logger = logging.getLogger("korea_market.v4.engines.spot.runner")


class SpotTradingRunner:
    """Unified asyncio event loop driving live & backtest Spot execution via pure `v4/core` ports."""

    def __init__(
        self,
        strategy: CompositeSpotStrategy,
        clock: IClock,
        market_data: IMarketDataPort,
        condition_search: Optional[IConditionSearchPort],
        feed: IRealtimeFeedPort,
        broker: IBrokerPort,
        risk_guard: IRiskGuard,
        execution_mode: ExecutionMode = "pessimistic",
        stale_entry_timeout_sec: float = 45.0,
        is_live_tick_driven: bool = False,
        audit_sink: Optional[IAuditSink] = None,
        condition_poll_interval_sec: Optional[float] = None,
        screener: Optional[IScreenerPort] = None,
        position_store: Optional[IPositionStore] = None,
        close_on_end: bool = True,
        watchlist: Optional[List[str]] = None,
    ) -> None:
        self.strategy = strategy
        self.clock = clock
        self.market_data = market_data
        self.condition_search = condition_search
        self.feed = feed
        self.broker = broker
        self.risk_guard = risk_guard
        self.execution_mode: ExecutionMode = execution_mode
        self.is_live_tick_driven = is_live_tick_driven
        self.audit_sink: IAuditSink = audit_sink if audit_sink is not None else NullAuditSink()
        self.condition_poll_interval_sec: Optional[float] = (
            max(0.0, float(condition_poll_interval_sec)) if condition_poll_interval_sec is not None else None
        )
        self.screener: Optional[IScreenerPort] = screener
        self.position_store: Optional[IPositionStore] = position_store
        self.close_on_end: bool = bool(close_on_end)
        self.watchlist: List[str] = list(watchlist or [])

        self.broker.set_execution_mode(self.execution_mode)
        self.executor = SpotOrderExecutor(
            strategy=strategy,
            broker=broker,
            clock=clock,
            risk_guard=risk_guard,
            stale_entry_timeout_sec=stale_entry_timeout_sec,
            unsubscribe_if_idle=self._unsubscribe_if_idle,
            audit_sink=self.audit_sink,
            position_store=self.position_store,
        )

        self._current_date: Optional[date] = None
        self._day_ready: bool = False
        self._running: bool = False
        self._market_open_time: time = time(9, 0)
        self._market_close_time: time = time(15, 30)
        self._day_features: Dict[str, SymbolFeatures] = {}
        self._day_prev_closes: Dict[str, float] = {}
        self._screener_ran_today: bool = False
        self._screener_attempts: int = 0
        self._post_auction_reconciled: bool = False
        self._post_open_reconciled: bool = False

    def _should_abort_condition_poll(self) -> bool:
        if not self._running or not self._day_ready or self._current_date is None:
            return True
        if self.strategy.is_daily_trading_completed or self.risk_guard.is_circuit_broken:
            return True
        return self.clock.now().time() > self.strategy.cutoff_time

    async def _condition_poll_loop(self) -> None:
        if (
            self.condition_poll_interval_sec is None
            or self.condition_search is None
            or self.strategy.discovery_mode != DiscoveryMode.CONDITION_SEARCH
        ):
            return
        while self._running and (self._current_date is None or not self._day_ready):
            await self.clock.sleep(0.1)
        while self._running:
            now_dt = self.clock.now()
            if now_dt.time() > self.strategy.cutoff_time or (
                self.strategy.is_daily_trading_completed and not self.strategy._pending_entry_symbols
            ):
                break
            if can_poll_conditions(self, now_dt):
                if self.strategy._daily_trade_count == 0 and not self.broker.get_positions():
                    bal = self.broker.get_balance()
                    self.strategy.refresh_effective_capital(bal.cash if bal is not None else None)
                seq = resolve_condition_seq(self._market_open_time, now_dt)
                cycle_start = pytime.monotonic()
                calls_before = int(self.condition_search.rest_call_count)
                try:
                    await process_condition_candidates(
                        self.strategy, self.condition_search, self.feed,
                        self._day_features, self._day_prev_closes, now_dt, seq,
                        audit_sink=self.audit_sink, should_abort=self._should_abort_condition_poll,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error("Condition poll loop error: %s", exc, exc_info=True)
                elapsed = max(0.0, pytime.monotonic() - cycle_start)
                calls_in_cycle = max(1, int(self.condition_search.rest_call_count) - calls_before)
                min_cycle = float(self.condition_search.compute_min_cycle_sec(calls_in_cycle))
                target_cycle = max(self.condition_poll_interval_sec, min_cycle)
                min_yield = 0.05 if target_cycle >= 0.1 else 0.0
                await self.clock.sleep(max(min_yield, target_cycle - elapsed))
            else:
                await self.clock.sleep(min(0.25, max(0.05, self.condition_poll_interval_sec or 0.25)))

    async def run(self, start_date: Optional[date] = None, end_date: Optional[date] = None) -> List[TradeRecord]:
        await self.broker.start()
        await self.feed.start()
        self._running = True
        poll_task: Optional[asyncio.Task[None]] = None
        if (
            self.condition_poll_interval_sec is not None
            and self.condition_search is not None
            and self.strategy.discovery_mode == DiscoveryMode.CONDITION_SEARCH
        ):
            poll_task = asyncio.create_task(self._condition_poll_loop(), name=f"ConditionPoll_{self.strategy.strategy_id}")
        try:
            async for ev in self.feed.stream_events(start_date=start_date, end_date=end_date):
                try:
                    await self._dispatch_event(ev)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error("Event dispatch error (%s): %s", type(ev).__name__, exc, exc_info=True)
            await self.finish_run()
        finally:
            self._running = False
            self._day_ready = False
            if poll_task is not None:
                poll_task.cancel()
                try:
                    await poll_task
                except asyncio.CancelledError:
                    pass
            self._current_date = None
            await self.feed.stop()
            await self.broker.stop()
        return self.broker.get_completed_trades()

    async def dispatch_external_event(self, ev: MarketEvent) -> None:
        await self._dispatch_event(ev)

    async def finish_run(self, force_close: Optional[bool] = None) -> None:
        do_close = self.close_on_end if force_close is None else bool(force_close)
        if self._current_date is not None and do_close:
            await self._on_day_close(self._current_date)

    async def _dispatch_event(self, ev: MarketEvent) -> None:
        await self._ensure_day_open(ev.date)
        await self.executor.drain_order_events()
        if isinstance(ev, MinutePulseEvent):
            await handle_minute_pulse(self, ev)
        elif isinstance(ev, TickEvent):
            await handle_tick(self, ev)
        elif isinstance(ev, BarCloseEvent):
            await handle_bar_close(self, ev)
        await self.executor.drain_order_events()

    async def _ensure_day_open(self, d: date) -> None:
        if self._current_date == d and self._day_ready:
            return
        self._day_ready = False
        if self._current_date is not None and self._current_date != d:
            await self._on_day_close(self._current_date)
        session = await self.market_data.get_session_schedule(d)
        self._day_features = await self.market_data.get_symbol_features(d)
        self._day_prev_closes = await self.market_data.get_prev_closes(d)
        self._market_open_time = session.market_open_time
        self._market_close_time = session.market_close_time

        self.executor.reset_day()
        self.risk_guard.on_day_open(d)
        self._screener_ran_today = False
        self._screener_attempts = 0
        self._post_auction_reconciled = False
        self._post_open_reconciled = False

        bal = self.broker.get_balance()
        carried = self.broker.get_positions() if self.strategy.allow_overnight else None
        self.strategy.on_day_open(
            d, session=session, features=self._day_features, prev_closes=self._day_prev_closes,
            cash=bal.cash, execution_mode=self.execution_mode, carried_positions=carried,
        )
        if self.strategy.discovery_mode == DiscoveryMode.WATCHLIST and self.watchlist:
            for sym in self.watchlist:
                hint = resolve_venue_hint(sym, None, None, self._day_features)
                if await self.feed.subscribe(sym, venue_hint=hint):
                    self.strategy._active_candidates.add(sym)
        if carried:
            for o in self.broker.get_pending_orders():
                if (o.reduce_only or not o.is_entry) and o.symbol in carried:
                    self.strategy._pending_exit_symbols.add(o.symbol)
            for sym, pos in carried.items():
                if pos and pos.quantity > 0:
                    hint: Dict[str, Any] = resolve_venue_hint(sym, None, None, self._day_features) or {}
                    if "is_nxt_eligible" in pos.metadata:
                        hint["is_nxt_eligible"] = bool(pos.metadata["is_nxt_eligible"])
                    elif "is_nxt_eligible" in hint:
                        pos.metadata["is_nxt_eligible"] = bool(hint["is_nxt_eligible"])
                    await self.feed.subscribe(sym, venue_hint=hint or None)
        self._current_date = d
        self._day_ready = True

    async def _on_day_close(self, d: date) -> None:
        await self.executor.drain_order_events()
        await self.broker.cancel_pending()
        await self.executor.drain_order_events()

        root_broker = getattr(self.broker, "inner", self.broker)
        protected = {s for s, p in root_broker.get_positions().items() if p and p.quantity > 0}
        protected.update(o.symbol for o in root_broker.get_pending_orders() if o.symbol)
        if not self.strategy.allow_overnight:
            for sym, pos in list(self.broker.get_positions().items()):
                if pos and pos.quantity > 0:
                    exec_p = pos.current_price if pos.current_price > 0.0 else pos.avg_price
                    await self.executor.submit_exit_order(
                        sym, pos.quantity, exec_p, "EOD_FAILSAFE_LIQUIDATION", self.clock.now()
                    )
                    protected.discard(sym)
        for sym in list(self.feed.active_symbols()):
            if sym not in protected:
                await self.feed.unsubscribe(sym)
        if self.strategy.allow_overnight and self.position_store is not None:
            self.position_store.save(root_broker.get_positions())

    async def _unsubscribe_if_idle(self, symbol: str) -> None:
        await unsubscribe_if_idle(self, symbol)
