"""Sim futures submit flow (extracted from broker.py)."""
from __future__ import annotations

import logging
from typing import Any

from v4.adapters.common._broker_common import emit_order_event, make_reject_event
from v4.adapters.common._futures_ledger import round_futures_tick
from v4.core.models import OrderEvent, OrderRequest, OrderSide, OrderStatus, OrderType

logger = logging.getLogger("korea_market.v4.adapters.sim.futures.broker_submit")


async def submit_order_for_broker(broker: Any, req: OrderRequest) -> OrderEvent:
    oid = req.client_order_id or f"mock_fut_{broker._order_seq}"
    broker._order_seq += 1
    dt = req.created_at or broker.clock.now()
    if broker._killed and not req.reduce_only:
        ev = make_reject_event(req, dt, "REJECTED_KILL_SWITCH_ACTIVE", order_id=oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev

    if req.order_type in (OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT):
        ev = OrderEvent(
            order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
            unfilled_quantity=req.quantity,
            requested_price=float(req.stop_price or req.price or 0.0),
            requested_quantity=req.quantity, dt=dt, submitted_at=dt,
            tag=req.tag, strategy_id=req.strategy_id, is_entry=req.is_entry, reduce_only=req.reduce_only,
        )
        with broker._lock:
            broker._pending_orders[oid] = ev
            broker._pending_reqs[oid] = req
        logger.info("[MOCK] ACCEPTED %s %s %s x%d @ %.2f (oid=%s)", req.order_type.value, req.side.value, req.symbol, req.quantity, ev.requested_price, oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev

    ref_px = float(req.price or broker._latest_prices.get(req.symbol, 0.0))
    if ref_px <= 0.0:
        ev = make_reject_event(req, dt, "MOCK_NO_REFERENCE_PRICE", order_id=oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev
    # MARKET fills land exactly at the submitted reference tick (coordinator /
    # runner already applied entry/exit slippage), matching the fast oracle.
    tick_sz = broker._contract_spec.tick_size if broker._contract_spec is not None else 0.25
    fill_px = round_futures_tick(ref_px, tick_size=tick_sz, side=req.side.value)
    logger.info("[MOCK] FILLED MARKET %s %s x%d @ %.2f (oid=%s tag=%s)", req.side.value, req.symbol, req.quantity, fill_px, oid, req.tag)
    return broker.record_external_fill(oid, req, fill_px, dt)
