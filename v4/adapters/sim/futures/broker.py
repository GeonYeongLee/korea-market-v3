"""Local simulated CME futures broker adapter (core IBrokerPort)."""
from __future__ import annotations

import logging
import threading
from datetime import date, datetime
from typing import Any

from v4.adapters.common._broker_common import emit_order_event, make_reject_event
from v4.adapters.common._futures_ledger import (
    apply_futures_fill,
    cme_contract_spec,
    compute_futures_balance,
    round_futures_tick,
    update_futures_mtm,
)
from v4.core.assets import FuturesContractSpec
from v4.core.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    RemotePositionSummary,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import BrokerCapabilities, ExecutionCallback, IBrokerPort, IClock, IPositionStore
from v4.core.registry import BrokerRegistry
from v4.core.rules.cme_futures import CmeFuturesPolicy

logger = logging.getLogger("korea_market.v4.adapters.sim.futures.broker")

_POLICY = CmeFuturesPolicy()


class SimFuturesBrokerAdapter(IBrokerPort):
    """Pure local simulated `IBrokerPort` for paper/mock live futures execution."""

    def __init__(
        self,
        profile: Any = None,
        *,
        initial_capital: float = 50_000.0,
        clock: IClock | None = None,
        slippage_mult: float = 1.0,
        contract_spec: FuturesContractSpec | None = None,
        account_id: str = "sim_futures",
    ) -> None:
        self._account_id = str(getattr(profile, "account_id", account_id) or account_id)
        self.initial_capital = float(initial_capital)
        from v4.adapters.sim.futures.clock import SimWallClock

        self.clock = clock or SimWallClock()
        self.slippage_mult = float(slippage_mult)
        self._contract_spec = contract_spec

        self.execution_mode: ExecutionMode = "pessimistic"
        self._lock = threading.RLock()
        self._callbacks: list[ExecutionCallback] = []
        self._positions: dict[str, Position] = {}
        self._pending_orders: dict[str, OrderEvent] = {}
        self._pending_reqs: dict[str, OrderRequest] = {}
        self._completed_trades: list[TradeRecord] = []
        self._latest_prices: dict[str, float] = {}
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
        return "sim_futures"

    @property
    def account_id(self) -> str:
        return self._account_id

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(
            supports_native_stop=True, supports_modify_stop=False, supports_oco=False,
            supports_limit_tp=True, supports_shorting=True, supports_extended_hours=True,
        )

    @property
    def last_reconcile_ok(self) -> bool:
        return True

    @property
    def last_sync_orders_ok(self) -> bool:
        return True

    @property
    def realized_pnl(self) -> float:
        return self._realized_pnl

    def resolve_contract(self, symbol_root: str, as_of: Any | None = None) -> tuple[str, str]:
        if self._contract_spec is not None and not self._contract_spec.rollover_enabled:
            return symbol_root, ""
        as_date = as_of.date() if isinstance(as_of, datetime) else as_of
        return _POLICY.resolve_front_month(symbol_root, as_of=as_date or date.today(), year_digits=2)

    def resolve_symbol(self, root: str, as_of: date | None = None) -> tuple[str, str]:
        return self.resolve_contract(root, as_of=as_of)

    def contract_spec(self, symbol: str) -> tuple[float, float]:
        return cme_contract_spec(symbol, contract_spec=self._contract_spec)

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        self.execution_mode = mode

    def get_positions(self) -> dict[str, Position]:
        with self._lock:
            return dict(self._positions)

    def get_position(self, symbol: str) -> Position | None:
        with self._lock:
            return self._positions.get(symbol)

    def get_pending_orders(self) -> list[OrderEvent]:
        with self._lock:
            return list(self._pending_orders.values())

    def get_completed_trades(self) -> list[TradeRecord]:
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
            self._match_resting_on_bar(bar)

    def _match_resting_on_bar(self, bar: MinuteBar) -> None:
        from v4.adapters.sim.futures.resting import pick_all_winners

        for winner_pend, winner_req, win_price in pick_all_winners(bar, self._pending_orders, self._pending_reqs, self.execution_mode):
            with self._lock:
                self._pending_orders.pop(winner_pend.order_id, None)
                self._pending_reqs.pop(winner_pend.order_id, None)
                if winner_req.oco_group:
                    for oid2, pend2 in list(self._pending_orders.items()):
                        req2 = self._pending_reqs.get(oid2)
                        if req2 is not None and req2.oco_group == winner_req.oco_group and pend2.symbol == winner_req.symbol:
                            self._pending_orders.pop(oid2, None)
                            self._pending_reqs.pop(oid2, None)
            self.record_external_fill(winner_pend.order_id, winner_req, float(win_price), bar.dt)

    def on_tick(self, tick: TickEvent) -> None:
        with self._lock:
            update_futures_mtm(
                self._positions,
                self._latest_prices,
                tick.symbol,
                tick.price,
                contract_spec=self._contract_spec,
            )

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def reconcile_positions(self, position_store: IPositionStore | None = None) -> dict[str, Position]:
        if position_store is None:
            with self._lock:
                return dict(self._positions)
        loaded = position_store.load()
        by_sym = {p.symbol: p for p in loaded.values() if p.quantity > 0}
        with self._lock:
            self._positions = by_sym
            return dict(self._positions)

    async def query_remote_positions(self) -> RemotePositionSummary:
        from v4.adapters.sim.futures.state import remote_positions

        with self._lock:
            return remote_positions(self._positions)

    async def is_order_still_open(self, order_id: str, symbol: str = "") -> tuple[bool, bool]:
        with self._lock:
            return True, any(ev.order_id == order_id for ev in self._pending_orders.values())

    async def lookup_order_fill(self, order_id: str, symbol: str = "") -> OrderEvent | None:
        from v4.adapters.sim.futures.state import lookup_fill

        with self._lock:
            return lookup_fill(order_id, self._pending_orders, self._completed_trades)

    def record_external_fill(
        self, order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: int | None = None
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
        from v4.adapters.sim.futures.broker_submit import submit_order_for_broker

        return await submit_order_for_broker(self, req)

    async def submit_oco_orders(self, orders):  # type: ignore[override]
        return [await self.submit_order(req) for req in orders]

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
        with self._lock:
            removed = self._pending_orders.pop(order_id, None) is not None
            self._pending_reqs.pop(order_id, None)
        emit_order_event(self._callbacks, OrderEvent(
            order_id=order_id, symbol=symbol, side=OrderSide.SELL, status=OrderStatus.CANCELLED,
            dt=self.clock.now(), message="CANCELLED",
        ), logger) if removed else None
        logger.info("[MOCK] CANCEL oid=%s symbol=%s ok=%s", order_id, symbol, removed)
        return removed

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        cancelled: list[str] = []
        for oid, ev in list(self._pending_orders.items()):
            if symbol is not None and ev.symbol != symbol:
                continue
            if await self.cancel_order(oid, symbol=ev.symbol, qty=ev.unfilled_quantity or ev.requested_quantity):
                cancelled.append(oid)
        return cancelled

    async def sync_open_orders(self) -> list[OrderEvent]:
        with self._lock:
            return list(self._pending_orders.values())

    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> dict[str, Any]:
        from v4.adapters.sim.futures.kill_switch import emergency_kill_switch_for_broker as _ks
        return await _ks(self, reason)

    async def check_connectivity(self) -> tuple[bool, str]:
        return True, "Local SimFuturesBrokerAdapter ready (0 external order calls)"


MockFuturesBrokerAdapter = SimFuturesBrokerAdapter
BrokerRegistry.register("sim_futures", SimFuturesBrokerAdapter)
