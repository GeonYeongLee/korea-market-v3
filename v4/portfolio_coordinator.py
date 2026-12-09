"""
Multi-Strategy Portfolio Coordinator & Scoped Broker Isolation for Korea Market v4.
Drives N `UnifiedTradingRunner` instances from 1 shared `IRealtimeFeedPort` and 1 `IBrokerPort`,
isolating positions, order events, and trades per `strategy_id` while sharing account cash.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import date, datetime

from v4.interfaces import (
    ExecutionCallback,
    IBrokerPort,
    IPositionStore,
    IRealtimeFeedPort,
)
from v4.models import (
    AccountBalance,
    ExecutionMode,
    MarketEvent,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    TickEvent,
    TradeRecord,
)
from v4.runner import UnifiedTradingRunner

logger = logging.getLogger("korea_market.v4.portfolio_coordinator")


class ScopedBrokerAdapter(IBrokerPort):
    """Per-strategy view over a shared `IBrokerPort`, isolating positions, events, and trades."""

    def __init__(
        self,
        inner: IBrokerPort,
        strategy_id: str,
        *,
        drive_mtm: bool = True,
        position_store: IPositionStore | None = None,
        default_owner: bool = False,
    ) -> None:
        self.inner = inner
        self.strategy_id = str(strategy_id)
        self.drive_mtm = bool(drive_mtm)
        self.position_store = position_store
        self.default_owner = bool(default_owner)
        self._callbacks: list[ExecutionCallback] = []
        self._owned_order_ids: set[str] = set()
        self.inner.on_execution_event(self._on_inner_event)

    def _owns_position(self, pos: Position) -> bool:
        if pos.strategy_id:
            return pos.strategy_id == self.strategy_id
        return self.default_owner

    def _owns_event(self, ev: OrderEvent) -> bool:
        if ev.strategy_id:
            return ev.strategy_id == self.strategy_id
        return bool(ev.order_id and ev.order_id in self._owned_order_ids)

    def _on_inner_event(self, ev: OrderEvent) -> None:
        if not self._owns_event(ev):
            return
        if ev.side == OrderSide.BUY and ev.status in (
            OrderStatus.FILLED,
            OrderStatus.PARTIALLY_FILLED,
        ):
            pos = self.inner.get_position(ev.symbol)
            if pos is not None and not pos.strategy_id:
                pos.strategy_id = self.strategy_id
        if self.position_store is not None and ev.status == OrderStatus.FILLED:
            self.position_store.save(self.inner.get_positions())
        for cb in self._callbacks:
            cb(ev)

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        if self.drive_mtm:
            self.inner.set_execution_mode(mode)

    def get_balance(self) -> AccountBalance:
        bal = self.inner.get_balance()
        return AccountBalance(
            total_equity=bal.total_equity,
            cash=bal.cash,
            positions=self.get_positions(),
            initial_capital=bal.initial_capital,
            orderable_cash=bal.orderable_cash,
        )

    def get_positions(self) -> dict[str, Position]:
        return {s: p for s, p in self.inner.get_positions().items() if self._owns_position(p)}

    def get_position(self, symbol: str) -> Position | None:
        pos = self.inner.get_position(symbol)
        if pos is not None and self._owns_position(pos):
            return pos
        return None

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        if not req.strategy_id:
            req.strategy_id = self.strategy_id
        ret = await self.inner.submit_order(req)
        if ret.order_id:
            self._owned_order_ids.add(ret.order_id)
        if ret.side == OrderSide.BUY and ret.status in (
            OrderStatus.FILLED,
            OrderStatus.PARTIALLY_FILLED,
        ):
            pos = self.inner.get_position(req.symbol)
            if pos is not None:
                pos.strategy_id = self.strategy_id
        if self.position_store is not None and ret.status == OrderStatus.FILLED:
            self.position_store.save(self.inner.get_positions())
        return ret

    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        return await self.inner.cancel_order(order_id, symbol=symbol)

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        cancelled: list[str] = []
        for pend in self.get_pending_orders():
            if symbol is not None and pend.symbol != symbol:
                continue
            if await self.inner.cancel_order(pend.order_id, symbol=pend.symbol):
                cancelled.append(pend.order_id)
        return cancelled

    async def sync_open_orders(self) -> list[OrderEvent]:
        events = await self.inner.sync_open_orders()
        return [ev for ev in events if self._owns_event(ev)]

    def on_bar(self, bar: MinuteBar) -> None:
        if self.drive_mtm:
            self.inner.on_bar(bar)

    def on_tick(self, tick: TickEvent) -> None:
        if self.drive_mtm:
            self.inner.on_tick(tick)

    def get_pending_orders(self) -> list[OrderEvent]:
        return [o for o in self.inner.get_pending_orders() if self._owns_event(o)]

    def get_completed_trades(self) -> list[TradeRecord]:
        return [
            t
            for t in self.inner.get_completed_trades()
            if (t.strategy_id == self.strategy_id) or (not t.strategy_id and self.default_owner)
        ]


class PortfolioCoordinator:
    """Runs multiple `UnifiedTradingRunner` strategies over 1 shared feed & 1 shared broker."""

    def __init__(
        self,
        feed: IRealtimeFeedPort,
        broker: IBrokerPort,
        runners: list[UnifiedTradingRunner],
    ) -> None:
        self.feed = feed
        self.broker = broker
        self.runners = runners

    def protected_symbols(self) -> set[str]:
        protected = {s for s, p in self.broker.get_positions().items() if p and p.quantity > 0}
        protected.update(o.symbol for o in self.broker.get_pending_orders() if o.symbol)
        return protected

    def should_continue_day(self, dt: datetime) -> bool:
        t = dt.time()
        return bool(self.protected_symbols()) or any(
            r.strategy.should_continue_day(t) for r in self.runners
        )

    async def run(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> list[TradeRecord]:
        await self.feed.start()
        for r in self.runners:
            r._running = True
        poll_tasks: list[asyncio.Task[None]] = [
            asyncio.create_task(
                r._condition_poll_loop(), name=f"ConditionPoll_{r.strategy.strategy_id}"
            )
            for r in self.runners
            if r.condition_poll_interval_sec is not None and r.screener is None
        ]
        try:
            async for ev in self.feed.stream_events(start_date=start_date, end_date=end_date):
                await self.dispatch_event(ev)
            await self.finish_all()
        finally:
            for r in self.runners:
                r._running = False
                r._day_ready = False
            for task in poll_tasks:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            for r in self.runners:
                r._current_date = None
            await self.feed.stop()
        return self.broker.get_completed_trades()

    async def dispatch_event(self, ev: MarketEvent) -> None:
        for r in self.runners:
            try:
                await r.dispatch_external_event(ev)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error(
                    "Coordinator dispatch error (%s): %s",
                    r.strategy.strategy_id,
                    exc,
                    exc_info=True,
                )

    async def finish_all(self, force_close: bool | None = None) -> None:
        for r in self.runners:
            await r.finish_run(force_close=force_close)
