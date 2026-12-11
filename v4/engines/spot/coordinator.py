"""Multi-Strategy Spot Coordinator & Full-Delegation ScopedBrokerAdapter (`v4/engines/spot/coordinator.py`)."""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple, Union

from v4.core.models import (
    AccountBalance,
    ExecutionMode,
    MarketEvent,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    RemotePositionSummary,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import (
    BrokerCapabilities,
    DiscoveryMode,
    ExecutionCallback,
    IBrokerPort,
    IPositionStore,
    IRealtimeFeedPort,
)
from v4.engines.spot.runner import SpotTradingRunner

logger = logging.getLogger("korea_market.v4.engines.spot.coordinator")


class ScopedBrokerAdapter(IBrokerPort):
    """Per-strategy scoped view over a shared root `IBrokerPort`, delegating all methods cleanly."""

    def __init__(
        self,
        inner: IBrokerPort,
        strategy_id: str,
        *,
        drive_mtm: bool = True,
        position_store: Optional[IPositionStore] = None,
        default_owner: bool = False,
        owns_lifecycle: bool = True,
    ) -> None:
        self.inner = inner
        self.strategy_id = str(strategy_id)
        self.drive_mtm = bool(drive_mtm)
        self.position_store = position_store
        self.default_owner = bool(default_owner)
        self.owns_lifecycle = bool(owns_lifecycle)
        self._callbacks: List[ExecutionCallback] = []
        self._owned_order_ids: Set[str] = set()
        self.inner.on_execution_event(self._on_inner_event)

    @property
    def broker_name(self) -> str:
        return self.inner.broker_name

    @property
    def account_id(self) -> str:
        return self.inner.account_id

    @property
    def is_simulated(self) -> bool:
        return self.inner.is_simulated

    @property
    def last_reconcile_ok(self) -> bool:
        return self.inner.last_reconcile_ok

    @property
    def last_sync_orders_ok(self) -> bool:
        return self.inner.last_sync_orders_ok

    @property
    def realized_pnl(self) -> float:
        return self.inner.realized_pnl

    def capabilities(self) -> BrokerCapabilities:
        return self.inner.capabilities()

    def _owns_position(self, pos: Position) -> bool:
        return (pos.strategy_id == self.strategy_id) if pos.strategy_id else self.default_owner

    def _owns_event(self, ev: OrderEvent) -> bool:
        if ev.strategy_id:
            return ev.strategy_id == self.strategy_id
        return bool(ev.order_id and ev.order_id in self._owned_order_ids)

    def _on_inner_event(self, ev: OrderEvent) -> None:
        if not self._owns_event(ev):
            return
        if ev.is_entry and not ev.reduce_only and ev.status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED):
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

    def set_sim_tp_hint(self, symbol: str, tp_price: Optional[float]) -> None:
        self.inner.set_sim_tp_hint(symbol, tp_price)

    def resolve_contract(
        self, symbol_root: str, as_of: Optional[Union[date, datetime]] = None
    ) -> Tuple[str, str]:
        return self.inner.resolve_contract(symbol_root, as_of=as_of)

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: Optional[int] = None
    ) -> OrderEvent:
        if not req.strategy_id:
            req.strategy_id = self.strategy_id
        return self.inner.record_external_fill(order_id, req, fill_px, dt, fill_qty=fill_qty)

    async def start(self) -> None:
        if self.owns_lifecycle:
            await self.inner.start()

    async def stop(self) -> None:
        if self.owns_lifecycle:
            await self.inner.stop()

    async def check_connectivity(self) -> Tuple[bool, str]:
        return await self.inner.check_connectivity()

    def get_balance(self) -> AccountBalance:
        bal = self.inner.get_balance()
        return AccountBalance(
            total_equity=bal.total_equity, cash=bal.cash,
            positions=self.get_positions(), initial_capital=bal.initial_capital, currency=bal.currency,
        )

    def get_positions(self) -> Dict[str, Position]:
        return {s: p for s, p in self.inner.get_positions().items() if self._owns_position(p)}

    def get_position(self, symbol: str) -> Optional[Position]:
        pos = self.inner.get_position(symbol)
        return pos if (pos is not None and self._owns_position(pos)) else None

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        if not req.strategy_id:
            req.strategy_id = self.strategy_id
        ret = await self.inner.submit_order(req)
        if ret.order_id:
            self._owned_order_ids.add(ret.order_id)
        if req.is_entry and not req.reduce_only and ret.status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED):
            pos = self.inner.get_position(req.symbol)
            if pos is not None:
                pos.strategy_id = self.strategy_id
        if self.position_store is not None and ret.status == OrderStatus.FILLED:
            self.position_store.save(self.inner.get_positions())
        return ret

    async def submit_oco_orders(self, orders: Sequence[OrderRequest]) -> List[OrderEvent]:
        for r in orders:
            if not r.strategy_id:
                r.strategy_id = self.strategy_id
        return await self.inner.submit_oco_orders(orders)

    async def modify_order(
        self, order_id: str, symbol: str = "", new_price: Optional[float] = None,
        new_stop_price: Optional[float] = None, new_qty: Optional[int] = None,
    ) -> OrderEvent:
        if not any(o.order_id == order_id for o in self.get_pending_orders()):
            raise PermissionError(f"Order {order_id!r} does not belong to strategy {self.strategy_id!r}")
        return await self.inner.modify_order(
            order_id, symbol=symbol, new_price=new_price, new_stop_price=new_stop_price, new_qty=new_qty
        )

    async def cancel_order(self, order_id: str, symbol: str = "", qty: Optional[int] = None) -> bool:
        return await self.inner.cancel_order(order_id, symbol=symbol, qty=qty)

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        cancelled: List[str] = []
        for pend in self.get_pending_orders():
            if symbol is not None and pend.symbol != symbol:
                continue
            if await self.inner.cancel_order(pend.order_id, symbol=pend.symbol):
                cancelled.append(pend.order_id)
        return cancelled

    async def sync_open_orders(self) -> List[OrderEvent]:
        return [ev for ev in await self.inner.sync_open_orders() if self._owns_event(ev)]

    async def query_remote_positions(self) -> RemotePositionSummary:
        return await self.inner.query_remote_positions()

    async def reconcile_positions(self, position_store: Optional[IPositionStore] = None) -> Dict[str, Position]:
        await self.inner.reconcile_positions(position_store=position_store)
        return self.get_positions()

    async def is_order_still_open(self, order_id: str, symbol: str = "") -> Tuple[bool, bool]:
        return await self.inner.is_order_still_open(order_id, symbol=symbol)

    async def lookup_order_fill(self, order_id: str, symbol: str = "") -> Optional[OrderEvent]:
        ev = await self.inner.lookup_order_fill(order_id, symbol=symbol)
        return ev if (ev is not None and self._owns_event(ev)) else None

    async def settle_delay(self, seconds: float) -> None:
        await self.inner.settle_delay(seconds)

    def on_bar(self, bar: MinuteBar) -> None:
        if self.drive_mtm:
            self.inner.on_bar(bar)

    def on_tick(self, tick: TickEvent) -> None:
        if self.drive_mtm:
            self.inner.on_tick(tick)

    def get_pending_orders(self) -> List[OrderEvent]:
        return [o for o in self.inner.get_pending_orders() if self._owns_event(o)]

    def get_completed_trades(self) -> List[TradeRecord]:
        return [
            t for t in self.inner.get_completed_trades()
            if (t.strategy_id == self.strategy_id) or (not t.strategy_id and self.default_owner)
        ]

    def _lock_new_entries(self, reason: str) -> None:
        if self.owns_lifecycle or self.default_owner:
            self.inner._lock_new_entries(reason)


class SpotPortfolioCoordinator:
    """Runs multiple `SpotTradingRunner` instances sharing 1 feed & 1 broker with unified lifecycle."""

    def __init__(self, feed: IRealtimeFeedPort, broker: IBrokerPort, runners: List[SpotTradingRunner]) -> None:
        self.feed = feed
        self.broker = broker
        self.runners = runners

    def protected_symbols(self) -> Set[str]:
        protected = {s for s, p in self.broker.get_positions().items() if p and p.quantity > 0}
        protected.update(o.symbol for o in self.broker.get_pending_orders() if o.symbol)
        return protected

    def should_continue_day(self, dt: datetime) -> bool:
        t = dt.time()
        return bool(self.protected_symbols()) or any(r.strategy.should_continue_day(t) for r in self.runners)

    async def run(self, start_date: Optional[date] = None, end_date: Optional[date] = None) -> List[TradeRecord]:
        await self.broker.start()
        await self.feed.start()
        for r in self.runners:
            r._running = True
        poll_tasks: List[asyncio.Task[None]] = [
            asyncio.create_task(r._condition_poll_loop(), name=f"ConditionPoll_{r.strategy.strategy_id}")
            for r in self.runners
            if r.condition_poll_interval_sec is not None
            and r.condition_search is not None
            and r.strategy.discovery_mode == DiscoveryMode.CONDITION_SEARCH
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
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            for r in self.runners:
                r._current_date = None
            await self.feed.stop()
            await self.broker.stop()
        return self.broker.get_completed_trades()

    async def dispatch_event(self, ev: MarketEvent) -> None:
        for r in self.runners:
            try:
                await r.dispatch_external_event(ev)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("Coordinator dispatch error (%s): %s", r.strategy.strategy_id, exc, exc_info=True)

    async def finish_all(self, force_close: Optional[bool] = None) -> None:
        for r in self.runners:
            await r.finish_run(force_close=force_close)
