"""
Unified Async Trading Loop for Korea Market v4 (Live & Backtest).
Communicates strictly through `v4/interfaces.py` ports and `CompositeStrategyV4`.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time as pytime
from datetime import date, time

from v4.audit_sink import NullAuditSink
from v4.candidate_gate import process_condition_candidates
from v4.event_handlers import (
    can_poll_conditions,
    handle_bar_close,
    handle_minute_pulse,
    handle_tick,
    resolve_condition_seq,
    unsubscribe_if_idle,
)
from v4.exit_execution import LimitExitTracker
from v4.interfaces import (
    IAuditSink,
    IBrokerPort,
    IClock,
    IConditionSearchPort,
    IMarketDataPort,
    IOrderBookPort,
    IPositionStore,
    IRealtimeFeedPort,
    IRiskGuard,
    IScreenerPort,
)
from v4.models import (
    BarCloseEvent,
    ExecutionMode,
    MarketEvent,
    MinutePulseEvent,
    SymbolFeatures,
    TickEvent,
    TradeRecord,
)
from v4.order_executor import OrderExecutor
from v4.strategy.composite import CompositeStrategyV4

logger = logging.getLogger("korea_market.v4.runner")


class UnifiedTradingRunner:
    """Single canonical asyncio event loop driving both backtest and live KIS execution."""

    def __init__(
        self,
        strategy: CompositeStrategyV4,
        clock: IClock,
        market_data: IMarketDataPort,
        condition_search: IConditionSearchPort,
        feed: IRealtimeFeedPort,
        broker: IBrokerPort,
        risk_guard: IRiskGuard,
        execution_mode: ExecutionMode = "pessimistic",
        stale_buy_timeout_sec: float = 45.0,
        is_live_tick_driven: bool = False,
        audit_sink: IAuditSink | None = None,
        condition_poll_interval_sec: float | None = None,
        screener: IScreenerPort | None = None,
        position_store: IPositionStore | None = None,
        close_on_end: bool = True,
        *,
        order_book: IOrderBookPort | None = None,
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
        self.condition_poll_interval_sec: float | None = (
            max(0.0, float(condition_poll_interval_sec))
            if condition_poll_interval_sec is not None
            else None
        )
        self.screener: IScreenerPort | None = screener
        self.position_store: IPositionStore | None = position_store
        self.close_on_end: bool = bool(close_on_end)

        self.broker.set_execution_mode(self.execution_mode)
        self.executor = OrderExecutor(
            strategy=strategy,
            broker=broker,
            clock=clock,
            risk_guard=risk_guard,
            stale_buy_timeout_sec=stale_buy_timeout_sec,
            unsubscribe_if_idle=self._unsubscribe_if_idle,
            audit_sink=self.audit_sink,
            position_store=self.position_store,
            limit_exit_tracker=LimitExitTracker(enabled=is_live_tick_driven),
            order_book=order_book,
        )

        self._current_date: date | None = None
        self._day_ready: bool = False
        self._running: bool = False
        self._market_open_time: time = time(9, 0)
        self._market_close_time: time = time(15, 30)
        self._day_features: dict[str, SymbolFeatures] = {}
        self._day_prev_closes: dict[str, float] = {}
        self._screener_ran_today: bool = False
        self._screener_attempts: int = 0
        self._post_auction_reconciled: bool = False
        self._post_open_reconciled: bool = False

    def _should_abort_condition_poll(self) -> bool:
        if not self._running or not self._day_ready or self._current_date is None:
            return True
        if self.strategy.is_entry_capacity_exhausted or self.risk_guard.is_circuit_broken:
            return True
        return self.clock.now().time() > self.strategy.cutoff_time

    async def _condition_poll_loop(self) -> None:
        if self.condition_poll_interval_sec is None or self.screener is not None:
            return
        while self._running and (self._current_date is None or not self._day_ready):
            await self.clock.sleep(0.1)
        while self._running:
            now_dt = self.clock.now()
            # Only the cutoff or the irreversible daily trade cap ends this
            # loop. Temporarily full slots merely pause polling (via
            # can_poll_conditions) so a later exit can refill its slot.
            if now_dt.time() > self.strategy.cutoff_time or (
                self.strategy.is_daily_trading_completed and not self.strategy._pending_buy_symbols
            ):
                break
            if can_poll_conditions(self, now_dt):
                if self.strategy._daily_trade_count == 0 and not self.broker.get_positions():
                    bal = self.broker.get_balance()
                    self.strategy.refresh_effective_capital(
                        bal.sizing_cash if bal is not None else None
                    )
                seq = resolve_condition_seq(self._market_open_time, now_dt)
                cycle_start = pytime.monotonic()
                calls_before = int(getattr(self.condition_search, "rest_call_count", 0))
                try:
                    await process_condition_candidates(
                        self.strategy,
                        self.condition_search,
                        self.feed,
                        self._day_features,
                        self._day_prev_closes,
                        now_dt,
                        seq,
                        audit_sink=self.audit_sink,
                        should_abort=self._should_abort_condition_poll,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error("Condition poll loop error: %s", exc, exc_info=True)
                elapsed = max(0.0, pytime.monotonic() - cycle_start)
                calls_in_cycle = max(
                    1, int(getattr(self.condition_search, "rest_call_count", 0)) - calls_before
                )
                compute_min_cycle = getattr(self.condition_search, "compute_min_cycle_sec", None)
                target_cycle = (
                    max(self.condition_poll_interval_sec, float(compute_min_cycle(calls_in_cycle)))
                    if callable(compute_min_cycle)
                    else self.condition_poll_interval_sec
                )
                min_yield = 0.05 if target_cycle >= 0.1 else 0.0
                await self.clock.sleep(max(min_yield, target_cycle - elapsed))
            else:
                await self.clock.sleep(
                    min(0.25, max(0.05, self.condition_poll_interval_sec or 0.25))
                )

    async def run(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> list[TradeRecord]:
        await self.feed.start()
        self._running = True
        poll_task: asyncio.Task[None] | None = None
        if self.condition_poll_interval_sec is not None and self.screener is None:
            poll_task = asyncio.create_task(
                self._condition_poll_loop(), name=f"ConditionPoll_{self.strategy.strategy_id}"
            )
        try:
            async for ev in self.feed.stream_events(start_date=start_date, end_date=end_date):
                try:
                    await self._dispatch_event(ev)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error(
                        "Event dispatch error (%s): %s", type(ev).__name__, exc, exc_info=True
                    )
            await self.finish_run()
        finally:
            self._running = False
            self._day_ready = False
            if poll_task is not None:
                poll_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await poll_task
            self._current_date = None
            await self.feed.stop()
        return self.broker.get_completed_trades()

    async def dispatch_external_event(self, ev: MarketEvent) -> None:
        """Coordinator entrypoint to dispatch a shared MarketEvent to this runner."""
        await self._dispatch_event(ev)

    async def finish_run(self, force_close: bool | None = None) -> None:
        """Flushes day close at stream end (honoring `allow_overnight` and `close_on_end`)."""
        do_close = self.close_on_end if force_close is None else bool(force_close)
        if self._current_date is not None and do_close:
            await self._on_day_close()

    async def _dispatch_event(self, ev: MarketEvent) -> None:
        await self._ensure_day_open(ev.date)
        await self.executor.drain_order_events()
        if isinstance(ev, MinutePulseEvent):
            await self._handle_minute_pulse(ev)
        elif isinstance(ev, TickEvent):
            await self._handle_tick(ev)
        elif isinstance(ev, BarCloseEvent):
            await self._handle_bar_close(ev)
        await self.executor.drain_order_events()

    async def _ensure_day_open(self, d: date) -> None:
        if self._current_date == d and self._day_ready:
            return
        self._day_ready = False
        if self._current_date is not None and self._current_date != d:
            await self._on_day_close()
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
            d,
            session=session,
            features=self._day_features,
            prev_closes=self._day_prev_closes,
            cash=bal.cash,
            execution_mode=self.execution_mode,
            carried_positions=carried,
        )
        if carried:
            for o in self.broker.get_pending_orders():
                if o.side.value == "SELL" and o.symbol in carried:
                    self.strategy._pending_sell_symbols.add(o.symbol)
            for sym, pos in carried.items():
                if pos and pos.quantity > 0:
                    feat = self._day_features.get(sym)
                    is_nxt = pos.metadata.get("is_nxt_eligible")
                    if is_nxt is None and feat is not None:
                        is_nxt = feat.is_nxt_eligible
                        if is_nxt is not None:
                            pos.metadata["is_nxt_eligible"] = bool(is_nxt)
                    await self.feed.subscribe(sym, is_nxt=is_nxt)
        self._current_date = d
        self._day_ready = True

    async def _on_day_close(self) -> None:
        await self.executor.drain_order_events()
        await self.broker.cancel_pending()
        await self.executor.drain_order_events()

        root_broker = getattr(self.broker, "inner", self.broker)
        protected = {s for s, p in root_broker.get_positions().items() if p and p.quantity > 0}
        protected.update(o.symbol for o in root_broker.get_pending_orders() if o.symbol)
        if not self.strategy.allow_overnight:
            for _attempt in range(3):
                pending = [
                    sym for sym, p in self.broker.get_positions().items() if p and p.quantity > 0
                ]
                if not pending:
                    break
                for sym in pending:
                    pos = self.broker.get_position(sym)
                    if not pos or pos.quantity <= 0:
                        continue
                    exec_p = pos.current_price if pos.current_price > 0.0 else pos.avg_price
                    ret = await self.executor.submit_exit_order(
                        sym, pos.quantity, exec_p, "EOD_FAILSAFE_LIQUIDATION", self.clock.now()
                    )
                    if ret is None or ret.status.name == "REJECTED":
                        logger.error(
                            "[EOD FAILSAFE] %s liquidation not accepted (ret=%s); will retry",
                            sym,
                            ret,
                        )
                        continue
                    protected.discard(sym)
                await self.executor.drain_order_events()
            leftover = [
                sym for sym, p in self.broker.get_positions().items() if p and p.quantity > 0
            ]
            if leftover:
                logger.error(
                    "[EOD FAILSAFE] unliquidated intraday positions after retries: %s",
                    leftover,
                )
                protected.update(leftover)
        for sym in list(self.feed.active_symbols()):
            if sym not in protected:
                await self.feed.unsubscribe(sym)
        if self.strategy.allow_overnight and self.position_store is not None:
            self.position_store.save(root_broker.get_positions())

    async def _unsubscribe_if_idle(self, symbol: str) -> None:
        await unsubscribe_if_idle(self, symbol)

    async def _handle_minute_pulse(self, ev: MinutePulseEvent) -> None:
        await handle_minute_pulse(self, ev)

    async def _handle_tick(self, tick: TickEvent) -> None:
        await handle_tick(self, tick)

    async def _handle_bar_close(self, ev: BarCloseEvent) -> None:
        await handle_bar_close(self, ev)
