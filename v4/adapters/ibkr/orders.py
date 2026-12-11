"""IBKR futures order execution helpers (shared by broker adapter)."""
from __future__ import annotations

import logging
from typing import Any

from v4.adapters.common._broker_common import emit_order_event, make_reject_event
from v4.core.models import OrderEvent, OrderRequest, OrderStatus, OrderType

logger = logging.getLogger("korea_market.v4.adapters.ibkr.orders")


async def submit_with_fill_poll(broker: Any, req: OrderRequest) -> OrderEvent:
    """Place MARKET order and poll for verified fill; resting orders return PENDING."""
    fallback_oid = req.client_order_id or f"ibkr_{broker._order_seq}"
    broker._order_seq += 1
    dt = req.created_at or broker.clock.now()
    if broker._killed and not req.reduce_only:
        ev = make_reject_event(req, dt, "REJECTED_KILL_SWITCH_ACTIVE", order_id=fallback_oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev
    ib = broker._ib
    if ib is None or (hasattr(ib, "isConnected") and not ib.isConnected()):
        ev = make_reject_event(req, dt, "IBKR_NOT_CONNECTED", order_id=fallback_oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev
    contract = await broker._qualify_contract(req.symbol)
    ib_order = broker._build_ib_order(req)
    try:
        trade = ib.placeOrder(contract, ib_order)
    except Exception as exc:
        ev = make_reject_event(req, dt, f"IBKR_PLACE_ERROR:{exc}", order_id=fallback_oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev
    oid = str(getattr(getattr(trade, "order", None), "orderId", "") or fallback_oid).strip()
    with broker._lock:
        broker._trades_by_id[oid] = trade
    if req.order_type == OrderType.MARKET:
        max_polls = max(1, int(round(broker.fill_timeout_sec / max(broker.fill_poll_sec, 0.01))))
        for i in range(max_polls):
            st_obj = getattr(trade, "orderStatus", None)
            status_str = str(getattr(st_obj, "status", "") or "")
            filled_q = int(round(float(getattr(st_obj, "filled", 0) or 0)))
            avg_px = float(getattr(st_obj, "avgFillPrice", 0.0) or 0.0)
            if status_str == "Filled" or (filled_q > 0 and avg_px > 0.0 and status_str in ("Cancelled", "ApiCancelled", "Inactive")):
                if filled_q > 0 and avg_px > 0.0:
                    from v4.adapters.ibkr.futures import _round_cme

                    return broker.record_external_fill(oid, req, _round_cme(avg_px, req.side.value), dt, fill_qty=filled_q)
                break
            if status_str in ("Cancelled", "ApiCancelled", "Inactive") and filled_q <= 0:
                ev = make_reject_event(req, dt, f"IBKR_UNFILLED:{oid}", order_id=oid)
                emit_order_event(broker._callbacks, ev, logger)
                return ev
            if i + 1 < max_polls and broker.fill_poll_sec > 0:
                await broker.clock.sleep(broker.fill_poll_sec)
        hit = broker._lookup_fill_tuple(oid)
        if hit is not None and hit[1] > 0 and hit[0] > 0.0:
            from v4.adapters.ibkr.futures import _round_cme

            return broker.record_external_fill(oid, req, _round_cme(hit[0], req.side.value), dt, fill_qty=hit[1])
        logger.critical("[%s] MARKET order oid=%s did not confirm fill within timeout; fail-closed FILL_UNVERIFIED!", broker.broker_name, oid)
        ev = make_reject_event(req, dt, f"FILL_UNVERIFIED:{oid}", order_id=oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev
    ev = OrderEvent(
        order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
        unfilled_quantity=req.quantity,
        requested_price=float(req.stop_price or req.price or 0.0),
        requested_quantity=req.quantity, dt=dt, submitted_at=dt,
        tag=req.tag, strategy_id=req.strategy_id, is_entry=req.is_entry, reduce_only=req.reduce_only,
    )
    with broker._lock:
        broker._pending_orders[oid] = ev
    emit_order_event(broker._callbacks, ev, logger)
    return ev


async def cancel_with_poll(broker: Any, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
    ib = broker._ib
    if ib is None:
        return False
    target_order = None
    trade = broker._trades_by_id.get(order_id)
    if trade is not None:
        target_order = getattr(trade, "order", None)
    if target_order is None:
        ok, trades = broker._find_open_trades()
        if ok:
            for t in trades:
                o = getattr(t, "order", None)
                if o is not None and str(getattr(o, "orderId", "")) == order_id:
                    target_order = o
                    break
    if target_order is None:
        return False
    try:
        cancel_res = ib.cancelOrder(target_order)
    except Exception as exc:
        logger.error("IBKR cancelOrder failed for oid=%s: %s", order_id, exc)
        return False
    if cancel_res is False:
        return False
    max_polls = max(1, int(round(broker.fill_timeout_sec / max(broker.fill_poll_sec, 0.01))))
    for i in range(max_polls):
        ok_chk, still_open = await broker.is_order_still_open(order_id, symbol=symbol)
        if ok_chk and not still_open:
            with broker._lock:
                broker._pending_orders.pop(order_id, None)
            return True
        if i + 1 < max_polls and broker.fill_poll_sec > 0:
            await broker.clock.sleep(broker.fill_poll_sec)
    return False
