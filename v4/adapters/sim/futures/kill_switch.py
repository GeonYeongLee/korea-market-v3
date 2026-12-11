"""Fail-closed kill-switch helpers for the Sim futures broker."""
from __future__ import annotations

import logging
from typing import Any

from v4.core.models import OrderRequest, OrderSide, OrderStatus, OrderType

logger = logging.getLogger("korea_market.v4.adapters.sim.futures.kill_switch")


async def emergency_kill_switch_for_broker(broker: Any, reason: str = "EMERGENCY_KILL_SWITCH") -> dict[str, Any]:
    """Cancel resting orders, then market-flatten positions without crossing uncancelled symbols."""
    logger.critical("[sim_futures] EMERGENCY KILL SWITCH ACTIVATED: %s", reason)
    broker._killed = True
    cancelled_ids: list[str] = []
    uncancelled_map: dict[str, str] = {}
    flattened: list[str] = []

    for oid, ev in list(broker._pending_orders.items()):
        q = ev.unfilled_quantity or ev.requested_quantity
        if await broker.cancel_order(oid, symbol=ev.symbol, qty=q):
            cancelled_ids.append(oid)
        else:
            uncancelled_map[oid] = ev.symbol

    uncancelled_orders = list(uncancelled_map.keys())
    uncancelled_symbols = {s for s in uncancelled_map.values() if s}

    for sym, pos in list(broker._positions.items()):
        orig_qty = int(pos.quantity)
        if orig_qty <= 0:
            continue
        if sym in uncancelled_symbols:
            logger.critical("[sim_futures] Kill switch skipped %s - uncancelled open orders %s remain!", sym, uncancelled_orders)
            continue
        close_side = OrderSide.SELL if pos.direction > 0 else OrderSide.BUY
        req = OrderRequest(
            symbol=sym, side=close_side, order_type=OrderType.MARKET,
            quantity=orig_qty, price=pos.current_price or pos.avg_price,
            tag=reason, created_at=broker.clock.now(),
            strategy_id=pos.strategy_id,
            asset_class=pos.asset_class or (broker._contract_spec.asset_class if broker._contract_spec is not None else "US_FUTURE"),
            is_entry=False, reduce_only=True,
        )
        ev = await broker.submit_order(req)
        if ev.status == OrderStatus.FILLED and ev.filled_quantity > 0:
            flattened.append(f"{sym}:{close_side.value}:{ev.filled_quantity}")

    return {
        "reason": reason,
        "cancelled_orders": cancelled_ids,
        "flattened_positions": flattened,
        "uncancelled_orders": uncancelled_orders,
        "orders_query_failed": False,
    }
