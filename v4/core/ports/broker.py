"""Pure Broker Execution Port (`IBrokerPort`, `BrokerCapabilities`, Fail-Closed Kill Switch)."""
from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from datetime import date, datetime
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple, Union

from v4.core.models.market import ExecutionMode, MinuteBar, TickEvent
from v4.core.models.order import OrderEvent, OrderRequest, OrderSide, OrderType
from v4.core.models.portfolio import (
    AccountBalance,
    Position,
    RemotePositionSummary,
    TradeRecord,
)
from v4.core.ports.store import IPositionStore

ExecutionCallback = Callable[[OrderEvent], Union[None, Awaitable[None]]]


@dataclass(frozen=True, slots=True)
class BrokerCapabilities:
    """Declares broker-supported execution features for strategy & guard routing."""

    supports_native_stop: bool = False
    supports_modify_stop: bool = False
    supports_oco: bool = False
    supports_limit_tp: bool = True
    supports_shorting: bool = False
    supports_extended_hours: bool = False


class IBrokerPort(ABC):
    """Unified broker port separating sync local state queries from async remote I/O."""

    @property
    @abstractmethod
    def broker_name(self) -> str: ...

    @property
    @abstractmethod
    def account_id(self) -> str: ...

    @property
    @abstractmethod
    def is_simulated(self) -> bool: ...

    @abstractmethod
    def capabilities(self) -> BrokerCapabilities: ...

    @abstractmethod
    def get_balance(self) -> AccountBalance: ...

    @abstractmethod
    def get_positions(self) -> Dict[str, Position]: ...

    @abstractmethod
    def get_position(self, symbol: str) -> Optional[Position]: ...

    @abstractmethod
    def get_pending_orders(self) -> List[OrderEvent]: ...

    @abstractmethod
    def get_completed_trades(self) -> List[TradeRecord]: ...

    @abstractmethod
    def on_execution_event(self, cb: ExecutionCallback) -> None: ...

    @abstractmethod
    def on_bar(self, bar: MinuteBar) -> None: ...

    @abstractmethod
    def on_tick(self, tick: TickEvent) -> None: ...

    @property
    def last_reconcile_ok(self) -> bool:
        return True

    @property
    def last_sync_orders_ok(self) -> bool:
        return True

    @property
    def realized_pnl(self) -> float:
        return 0.0

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        return None

    def set_sim_tp_hint(self, symbol: str, tp_price: Optional[float]) -> None:
        return None

    def resolve_contract(
        self, symbol_root: str, as_of: Optional[Union[date, datetime]] = None
    ) -> Tuple[str, str]:
        return symbol_root, ""

    def record_external_fill(
        self,
        order_id: str,
        req: OrderRequest,
        fill_px: float,
        dt: datetime,
        fill_qty: Optional[int] = None,
    ) -> OrderEvent:
        raise NotImplementedError("record_external_fill is not implemented")

    def _lock_new_entries(self, reason: str) -> None:
        return None

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def stop(self) -> None: ...

    @abstractmethod
    async def check_connectivity(self) -> Tuple[bool, str]: ...

    @abstractmethod
    async def submit_order(self, req: OrderRequest) -> OrderEvent: ...

    @abstractmethod
    async def cancel_order(
        self, order_id: str, symbol: str = "", qty: Optional[int] = None
    ) -> bool: ...

    @abstractmethod
    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]: ...

    async def submit_oco_orders(self, orders: Sequence[OrderRequest]) -> List[OrderEvent]:
        raise NotImplementedError("OCO orders are not supported by this broker")

    async def modify_order(
        self,
        order_id: str,
        symbol: str = "",
        new_price: Optional[float] = None,
        new_stop_price: Optional[float] = None,
        new_qty: Optional[int] = None,
    ) -> OrderEvent:
        raise NotImplementedError("Order modification is not supported by this broker")

    async def sync_open_orders(self) -> List[OrderEvent]:
        return list(self.get_pending_orders())

    async def query_remote_positions(self) -> RemotePositionSummary:
        long_q: Dict[str, int] = {}
        short_q: Dict[str, int] = {}
        for sym, pos in self.get_positions().items():
            if pos.quantity <= 0:
                continue
            if pos.direction > 0:
                long_q[sym] = pos.quantity
            else:
                short_q[sym] = pos.quantity
        return RemotePositionSummary(query_ok=True, long_qty=long_q, short_qty=short_q)

    async def reconcile_positions(
        self, position_store: Optional[IPositionStore] = None
    ) -> Dict[str, Position]:
        positions = self.get_positions()
        if position_store is not None:
            return position_store.reconcile_with_broker_positions(positions)
        return positions

    async def is_order_still_open(self, order_id: str, symbol: str = "") -> Tuple[bool, bool]:
        still = any(o.order_id == order_id for o in self.get_pending_orders())
        return True, still

    async def lookup_order_fill(self, order_id: str, symbol: str = "") -> Optional[OrderEvent]:
        return None

    async def settle_delay(self, seconds: float) -> None:
        await asyncio.sleep(max(0.0, float(seconds)))

    async def emergency_kill_switch(
        self, reason: str = "EMERGENCY_KILL_SWITCH"
    ) -> Dict[str, Any]:
        """Default Fail-Closed emergency flatten procedure."""
        self._lock_new_entries(reason)
        pending = await self.sync_open_orders()
        if not self.last_sync_orders_ok:
            return {
                "ok": False,
                "reason": reason,
                "aborted_reason": "SYNC_ORDERS_FAILED",
                "cancelled": [],
                "uncancelled_symbols": [],
                "flattened": [],
            }
        cancelled = await self.cancel_pending()
        uncancelled = set()
        for pend in pending:
            q_ok, still_open = await self.is_order_still_open(pend.order_id, pend.symbol)
            if (not q_ok) or still_open:
                uncancelled.add(pend.symbol)

        flattened: List[str] = []
        for sym, pos in list(self.get_positions().items()):
            if pos.quantity <= 0 or sym in uncancelled:
                continue
            exit_side = OrderSide.SELL if pos.direction > 0 else OrderSide.BUY
            req = OrderRequest(
                symbol=sym,
                side=exit_side,
                order_type=OrderType.MARKET,
                quantity=pos.quantity,
                tag=reason,
                strategy_id=pos.strategy_id,
                asset_class=pos.asset_class,
                is_entry=False,
                reduce_only=True,
            )
            await self.submit_order(req)
            flattened.append(sym)
        return {
            "ok": len(uncancelled) == 0,
            "reason": reason,
            "cancelled": cancelled,
            "uncancelled_symbols": sorted(uncancelled),
            "flattened": flattened,
        }
