"""Open-auction pending-exit handling for the Sim spot broker.

A KRX opening call-auction exit submitted before the regular session
(e.g. anchor 08:55 KRX 09:00 exit, price=None) cannot fill on premarket
prices. It rests as PENDING and executes at the first regular bar's open.
"""
from __future__ import annotations

from core.models import MinuteBar, OrderEvent, OrderRequest, OrderStatus


def is_open_auction_exit(req: OrderRequest) -> bool:
    """True for an auction exit submitted without a limit price."""
    return req.is_auction and not req.is_entry and req.reduce_only and (req.price is None or req.price <= 0.0)


def queue_open_auction_exit(broker, oid: str, req: OrderRequest, ev_dt) -> OrderEvent:
    """Register an open-auction exit as PENDING (fills at the regular open)."""
    ev = OrderEvent(
        order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
        unfilled_quantity=req.quantity, requested_price=0.0, requested_quantity=req.quantity,
        dt=ev_dt, submitted_at=ev_dt, client_order_id=req.client_order_id,
        message="PENDING_OPEN_AUCTION", tag=req.tag, strategy_id=req.strategy_id,
        is_entry=req.is_entry, reduce_only=req.reduce_only,
    )
    broker.pending_orders[oid] = ev
    broker._pending_reqs[oid] = (req, 0.0)
    broker._emit_event(ev)
    return ev


def pending_open_auction_exits(broker, bar: MinuteBar) -> None:
    """Fill resting open-auction exits for ``bar.symbol`` at ``bar.open``."""
    if bar.is_premarket or bar.open <= 0.0:
        return
    from adapters.sim.spot._dates import ensure_kst

    matched_ids = [
        oid for oid, (req, _) in broker._pending_reqs.items()
        if req.symbol == bar.symbol and req.is_auction and not req.is_entry and req.reduce_only
    ]
    for oid in matched_ids:
        req, res_cost = broker._pending_reqs.pop(oid)
        pend_ev = broker.pending_orders.pop(oid, None)
        broker._reserved_cash = 0.0 if not broker._pending_reqs else max(0.0, broker._reserved_cash - res_cost)
        submitted_at = pend_ev.submitted_at if pend_ev else ensure_kst(bar.dt)
        broker._execute_open_or_close(oid, req, float(bar.open), ensure_kst(bar.dt), submitted_at, "FILLED_OPEN_AUCTION")
