"""
Local Simulated Mock CME Futures Broker Adapter (`IFuturesBrokerPort`).

Runs live IBKR 1-minute market data with 100% realistic local order matching:
- Zero external broker REST / TWS order calls (zero KIS credentials required).
- Discrete NQ ($20/pt, $2.05/side) & MNQ ($2/pt, $0.62/side) contract economics.
- 0.25pt CME adverse tick snapping & slippage simulation.
- Resting protective STOP / LIMIT cache, kill-switch handling, and JsonPositionStore support.
"""
from __future__ import annotations

import logging
import threading
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

from v4.adapters._broker_common import emit_order_event, make_reject_event
from v4.adapters._futures_ledger import (
    apply_futures_fill,
    cme_contract_spec,
    compute_futures_balance,
    update_futures_mtm,
)
from v4.interfaces import ExecutionCallback, IClock, IPositionStore
from v4.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TickEvent,
    TradeRecord,
)
from v4.nq.models import FuturesContractSpec, resolve_cme_front_month, round_futures_tick
from v4.nq.ports import IFuturesBrokerPort, RemotePositionSummary

logger = logging.getLogger("korea_market.v4.adapters.mock_futures.broker")


class _MockWallClock(IClock):
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        import asyncio
        await asyncio.sleep(seconds)


class MockFuturesBrokerAdapter(IFuturesBrokerPort):
    """Pure local simulated `IFuturesBrokerPort` for paper/mock live NQ execution."""

    def __init__(
        self,
        initial_capital: float = 50_000.0,
        clock: Optional[IClock] = None,
        slippage_mult: float = 1.0,
        contract_spec: Optional[FuturesContractSpec] = None,
    ) -> None:
        self.initial_capital = float(initial_capital)
        self.clock = clock or _MockWallClock()
        self.slippage_mult = float(slippage_mult)
        self._contract_spec = contract_spec

        self._lock = threading.RLock()
        self._callbacks: List[ExecutionCallback] = []
        self._positions: Dict[str, Position] = {}
        self._pending_orders: Dict[str, OrderEvent] = {}
        self._completed_trades: List[TradeRecord] = []
        self._latest_prices: Dict[str, float] = {}
        self._cash: float = float(initial_capital)
        self._realized_pnl: float = 0.0
        self._order_seq: int = 1
        self._trade_seq: int = 1
        self._killed: bool = False

    @property
    def is_simulated(self) -> bool:
        return True

    @property
    def broker_name(self) -> str:
        return "MOCK"

    @property
    def last_reconcile_ok(self) -> bool:
        return True

    @property
    def last_sync_orders_ok(self) -> bool:
        return True

    @property
    def realized_pnl(self) -> float:
        return self._realized_pnl

    def resolve_symbol(self, root: str, as_of: Optional[date] = None) -> Tuple[str, str]:
        if self._contract_spec is not None and not self._contract_spec.rollover_enabled:
            return root, ""
        return resolve_cme_front_month(root, as_of=as_of, year_digits=2)

    def contract_spec(self, symbol: str) -> Tuple[float, float]:
        return cme_contract_spec(symbol, contract_spec=self._contract_spec)

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        return None

    def get_positions(self) -> Dict[str, Position]:
        with self._lock:
            return dict(self._positions)

    def get_position(self, symbol: str) -> Optional[Position]:
        with self._lock:
            return self._positions.get(symbol)

    def get_pending_orders(self) -> List[OrderEvent]:
        with self._lock:
            return list(self._pending_orders.values())

    def get_completed_trades(self) -> List[TradeRecord]:
        with self._lock:
            return list(self._completed_trades)

    def get_balance(self) -> AccountBalance:
        with self._lock:
            return compute_futures_balance(self._cash, self.initial_capital, self._positions)

    def on_bar(self, bar: MinuteBar) -> None:
        with self._lock:
            update_futures_mtm(
                self._positions,
                self._latest_prices,
                bar.symbol,
                bar.close,
                high=bar.high,
                low=bar.low,
                contract_spec=self._contract_spec,
            )

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            update_futures_mtm(
                self._positions,
                self._latest_prices,
                tick.symbol,
                tick.price,
                contract_spec=self._contract_spec,
            )

    def reconcile_positions(self, position_store: Optional[IPositionStore] = None) -> Dict[str, Position]:
        if position_store is None:
            with self._lock:
                return dict(self._positions)
        loaded = position_store.load()
        by_sym = {p.symbol: p for p in loaded.values() if p.quantity > 0}
        with self._lock:
            self._positions = by_sym
            return dict(self._positions)

    def query_remote_positions(self) -> RemotePositionSummary:
        long_qty: Dict[str, int] = {}
        short_qty: Dict[str, int] = {}
        with self._lock:
            for p in self._positions.values():
                if p.quantity <= 0:
                    continue
                if p.direction > 0:
                    long_qty[p.symbol] = long_qty.get(p.symbol, 0) + int(p.quantity)
                else:
                    short_qty[p.symbol] = short_qty.get(p.symbol, 0) + int(p.quantity)
        return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)

    def is_order_still_open(self, order_id: str) -> Tuple[bool, bool]:
        with self._lock:
            return True, any(ev.order_id == order_id for ev in self._pending_orders.values())

    def lookup_order_fill(self, order_id: str) -> Optional[Tuple[float, int]]:
        return None

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: Optional[int] = None
    ) -> OrderEvent:
        with self._lock:
            ev, self._cash, self._realized_pnl, self._trade_seq = apply_futures_fill(
                self._positions,
                self._completed_trades,
                self._cash,
                self._realized_pnl,
                self._trade_seq,
                order_id,
                req,
                fill_px,
                dt,
                fill_qty=fill_qty,
                contract_spec=self._contract_spec,
            )
        emit_order_event(self._callbacks, ev, logger)
        return ev

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        oid = req.client_order_id or f"mock_fut_{self._order_seq}"
        self._order_seq += 1
        dt = req.created_at or self.clock.now()
        if self._killed and not req.reduce_only:
            ev = make_reject_event(req, dt, "REJECTED_KILL_SWITCH_ACTIVE", order_id=oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        if req.order_type in (OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT):
            ev = OrderEvent(
                order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
                unfilled_quantity=req.quantity,
                requested_price=float(req.stop_price or req.price or 0.0),
                requested_quantity=req.quantity, dt=dt, submitted_at=dt,
                tag=req.tag, strategy_id=req.strategy_id,
            )
            with self._lock:
                self._pending_orders[oid] = ev
            logger.info("[MOCK] ACCEPTED %s %s %s x%d @ %.2f (oid=%s)", req.order_type.value, req.side.value, req.symbol, req.quantity, ev.requested_price, oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev

        ref_px = float(req.price or self._latest_prices.get(req.symbol, 0.0))
        if ref_px <= 0.0:
            ev = make_reject_event(req, dt, "MOCK_NO_REFERENCE_PRICE", order_id=oid)
            emit_order_event(self._callbacks, ev, logger)
            return ev
        tag_up = (req.tag or "").upper()
        tick_sz = self._contract_spec.tick_size if self._contract_spec is not None else 0.25
        slip_pts = (1.5 * tick_sz if ("SL" in tag_up or "STOP" in tag_up) else tick_sz) * self.slippage_mult
        raw = ref_px + slip_pts if req.side == OrderSide.BUY else ref_px - slip_pts
        fill_px = round_futures_tick(raw, tick_size=tick_sz, side=req.side.value)
        logger.info("[MOCK] FILLED MARKET %s %s x%d @ %.2f (oid=%s tag=%s)", req.side.value, req.symbol, req.quantity, fill_px, oid, req.tag)
        return self.record_external_fill(oid, req, fill_px, dt)

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int = 1) -> bool:
        with self._lock:
            removed = self._pending_orders.pop(order_id, None) is not None
        logger.info("[MOCK] CANCEL oid=%s symbol=%s ok=%s", order_id, symbol, removed)
        return removed

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        cancelled: List[str] = []
        for oid, ev in list(self._pending_orders.items()):
            if symbol is not None and ev.symbol != symbol:
                continue
            if await self.cancel_order(oid, symbol=ev.symbol, qty=ev.unfilled_quantity or ev.requested_quantity):
                cancelled.append(oid)
        return cancelled

    async def sync_open_orders(self) -> List[OrderEvent]:
        with self._lock:
            return list(self._pending_orders.values())

    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> Dict[str, Any]:
        logger.critical("🚨 [MOCK] EMERGENCY KILL SWITCH ACTIVATED: %s", reason)
        self._killed = True
        cancelled_ids: List[str] = []
        uncancelled_map: Dict[str, str] = {}
        flattened: List[str] = []

        for oid, ev in list(self._pending_orders.items()):
            q = ev.unfilled_quantity or ev.requested_quantity
            if await self.cancel_order(oid, symbol=ev.symbol, qty=q):
                cancelled_ids.append(oid)
            else:
                uncancelled_map[oid] = ev.symbol

        uncancelled_orders = list(uncancelled_map.keys())
        uncancelled_symbols = {s for s in uncancelled_map.values() if s}

        for sym, pos in list(self._positions.items()):
            orig_qty = int(pos.quantity)
            if orig_qty <= 0:
                continue
            if sym in uncancelled_symbols:
                logger.critical("[MOCK] Kill switch skipped %s — uncancelled open orders %s remain!", sym, uncancelled_orders)
                continue
            close_side = OrderSide.SELL if pos.direction > 0 else OrderSide.BUY
            req = OrderRequest(
                symbol=sym, side=close_side, order_type=OrderType.MARKET,
                quantity=orig_qty, price=pos.current_price or pos.avg_price,
                tag=reason, created_at=self.clock.now(),
                strategy_id=pos.strategy_id,
                asset_class=pos.asset_class or (self._contract_spec.asset_class if self._contract_spec is not None else "US_FUTURE"),
                is_entry=False, reduce_only=True,
            )
            ev = await self.submit_order(req)
            if ev.status == OrderStatus.FILLED and ev.filled_quantity > 0:
                flattened.append(f"{sym}:{close_side.value}:{ev.filled_quantity}")

        return {
            "reason": reason,
            "cancelled_orders": cancelled_ids,
            "flattened_positions": flattened,
            "uncancelled_orders": uncancelled_orders,
            "orders_query_failed": False,
        }

    def check_connectivity(self) -> Tuple[bool, str]:
        return True, "Local MockFuturesBrokerAdapter ready (0 external order calls)"
