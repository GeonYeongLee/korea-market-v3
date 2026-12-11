"""Self-contained synchronous broker/context stub for Stage-4 CompositeSpotStrategy audit."""
from __future__ import annotations

from datetime import datetime
from typing import Callable, Dict, List, Optional

from v4.core.models import (
    AccountBalance,
    MinuteBar,
    OrderEvent,
    OrderSide,
    OrderStatus,
    Position,
)


class _AuditContext:
    """Synchronous stub context supporting Stage-4 orchestration audit."""

    def __init__(self, initial_capital: float = 10_000_000.0) -> None:
        self.initial_capital = float(initial_capital)
        self.cash = float(initial_capital)
        self._positions: Dict[str, Position] = {}
        self._listeners: List[Callable[[OrderEvent], None]] = []
        self._current_dt: Optional[datetime] = None
        self._order_seq: int = 0

    def register_event_listener(self, cb: Callable[[OrderEvent], None]) -> None:
        self._listeners.append(cb)

    def on_bar(self, bar: MinuteBar) -> None:
        self._current_dt = bar.dt
        pos = self._positions.get(bar.symbol)
        if pos is not None and pos.quantity > 0:
            pos.current_price = bar.close
            pos.high_water_mark = max(pos.high_water_mark, bar.high)
            pos.low_water_mark = min(pos.low_water_mark, bar.low) if pos.low_water_mark > 0.0 else bar.low

    def get_balance(self) -> AccountBalance:
        equity = self.cash + sum(p.quantity * p.current_price for p in self._positions.values())
        return AccountBalance(
            total_equity=equity,
            cash=self.cash,
            positions=dict(self._positions),
            initial_capital=self.initial_capital,
        )

    def get_position(self, symbol: str) -> Optional[Position]:
        return self._positions.get(symbol)

    def buy(self, symbol: str, quantity: int, price: float, tag: str = "") -> Optional[str]:
        if quantity <= 0 or price <= 0.0 or (price * quantity) > self.cash:
            return None
        self._order_seq += 1
        oid = f"audit_buy_{self._order_seq}"
        self.cash -= price * quantity
        pos = Position(
            symbol=symbol,
            quantity=quantity,
            avg_price=price,
            current_price=price,
            high_water_mark=price,
            low_water_mark=price,
            entry_dt=self._current_dt,
            phase=1,
        )
        self._positions[symbol] = pos
        ev = OrderEvent(
            order_id=oid,
            symbol=symbol,
            side=OrderSide.BUY,
            status=OrderStatus.FILLED,
            filled_price=price,
            filled_quantity=quantity,
            cum_filled_quantity=quantity,
            requested_price=price,
            requested_quantity=quantity,
            dt=self._current_dt,
            tag=tag,
            is_entry=True,
            reduce_only=False,
        )
        for cb in self._listeners:
            cb(ev)
        return oid

    def liquidate(self, symbol: str, price: float, tag: str = "") -> Optional[str]:
        pos = self._positions.get(symbol)
        if pos is None or pos.quantity <= 0:
            return None
        self._order_seq += 1
        oid = f"audit_sell_{self._order_seq}"
        qty = pos.quantity
        fill_price = price if price > 0.0 else pos.current_price
        net_pnl = (fill_price - pos.avg_price) * qty
        self.cash += fill_price * qty
        self._positions.pop(symbol, None)
        ev = OrderEvent(
            order_id=oid,
            symbol=symbol,
            side=OrderSide.SELL,
            status=OrderStatus.FILLED,
            filled_price=fill_price,
            filled_quantity=qty,
            cum_filled_quantity=qty,
            requested_price=price,
            requested_quantity=qty,
            net_pnl=net_pnl,
            dt=self._current_dt,
            tag=tag,
            is_entry=False,
            reduce_only=True,
        )
        for cb in self._listeners:
            cb(ev)
        return oid
