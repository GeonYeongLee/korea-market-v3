"""Local-state query helpers for the Sim futures broker."""
from __future__ import annotations

from v4.core.models import OrderEvent, OrderSide, OrderStatus, RemotePositionSummary, TradeRecord


def remote_positions(positions: dict[str, object]) -> RemotePositionSummary:
    long_qty: dict[str, int] = {}
    short_qty: dict[str, int] = {}
    for p in positions.values():
        if p.quantity <= 0:  # type: ignore[attr-defined]
            continue
        if p.direction > 0:  # type: ignore[attr-defined]
            long_qty[p.symbol] = long_qty.get(p.symbol, 0) + int(p.quantity)  # type: ignore[attr-defined]
        else:
            short_qty[p.symbol] = short_qty.get(p.symbol, 0) + int(p.quantity)  # type: ignore[attr-defined]
    return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)


def lookup_fill(
    order_id: str,
    pending: dict[str, OrderEvent],
    completed: list[TradeRecord],
) -> OrderEvent | None:
    for ev in pending.values():
        if ev.order_id == order_id and ev.status == OrderStatus.FILLED:
            return ev
    for trade in completed:
        if str(getattr(trade, "order_id", "")) == order_id:
            return OrderEvent(
                order_id=order_id, symbol=trade.symbol,
                side=OrderSide.BUY if trade.side == "LONG" else OrderSide.SELL,
                status=OrderStatus.FILLED, filled_price=trade.exit_price,
                filled_quantity=trade.quantity, dt=trade.exit_dt,
            )
    return None
