"""KIS KR spot REST submit flow (extracted from broker.py)."""
from __future__ import annotations

from typing import Any

from adapters.kis.kr_spot.broker_orders import extract_order_ack, resolve_order_price, submit_rest_order
from adapters.kis.kr_spot.broker_state import drain_deferred_ws_fills, promote_deferred_ws_fill, reconcile_submit_ack
from core.models import OrderEvent, OrderSide, OrderType

MAX_CONSECUTIVE_BUY_REJECTIONS = 3


async def submit_order_for_broker(broker: Any, req: Any) -> OrderEvent:
    now_dt = req.created_at or broker.clock.now()
    oid = req.client_order_id or f"kis_{broker._order_seq}"
    broker._order_seq += 1
    if req.is_entry and broker._new_entries_locked:
        return broker._make_reject(oid, req, float(req.price or 0.0), now_dt, f"REJECTED_ENTRY_LOCKED:{broker._new_entries_locked}")
    if req.side == OrderSide.BUY and broker._consecutive_buy_rejections >= MAX_CONSECUTIVE_BUY_REJECTIONS:
        return broker._make_reject(oid, req, float(req.price or 0.0), now_dt, "BUY_LOCKOUT_CONSECUTIVE_REJECTIONS")

    rounded_price = resolve_order_price(req)
    exchange = req.exchange or ("KRX" if req.order_type == OrderType.MARKET else broker.venue.order_exchange(req.symbol, env=broker.profile.env))
    key = (req.symbol, req.side)
    with broker._lock:
        known_oids = set(broker._order_symbols.keys())
        broker._inflight_submits[key] = broker._inflight_submits.get(key, 0) + 1
        if req.strategy_id:
            broker._inflight_strategy_ids[key] = req.strategy_id
        if req.tag:
            broker._inflight_tags[key] = req.tag
    try:
        resp = await submit_rest_order(broker.client, req, rounded_price, exchange=exchange, known_order_ids=known_oids, phase2_wait_sec=broker.phase2_wait_sec)
        if str(resp.get("rt_cd", "")) != "0":
            if (promoted := promote_deferred_ws_fill(broker, req, rounded_price, now_dt)) is not None:
                if req.side == OrderSide.BUY:
                    broker._consecutive_buy_rejections = 0
                broker._emit_event(promoted)
                return promoted
            if req.side == OrderSide.BUY:
                broker._consecutive_buy_rejections += 1
            return broker._make_reject(oid, req, float(rounded_price or req.price or 0.0), now_dt, str(resp.get("msg1") or "ORDER_REJECTED"))
        if req.side == OrderSide.BUY:
            broker._consecutive_buy_rejections = 0

        odno, org_no, p2_qty, p2_px = extract_order_ack(resp, oid)
        broker.intent_store.record(odno, symbol=req.symbol, side=req.side.value, is_entry=req.is_entry, reduce_only=req.reduce_only, strategy_id=req.strategy_id, tag=req.tag, asset_class=req.asset_class.value if hasattr(req.asset_class, "value") else str(req.asset_class))
        actual_exchange = str(resp.get("_actual_exchange") or exchange or "")
        if odno and actual_exchange:
            with broker._lock:
                broker._order_exchanges[odno] = actual_exchange
        ev, should_emit = reconcile_submit_ack(broker, req, odno, org_no, p2_qty, p2_px, float(rounded_price or req.price or 0.0), str(resp.get("msg1") or ""), now_dt)
        if should_emit:
            broker._emit_event(ev)
        return ev
    finally:
        with broker._lock:
            rem_in = broker._inflight_submits.get(key, 1) - 1
            if rem_in <= 0:
                broker._inflight_submits.pop(key, None)
                broker._inflight_strategy_ids.pop(key, None)
                broker._inflight_tags.pop(key, None)
            else:
                broker._inflight_submits[key] = rem_in
        if rem_in <= 0:
            for ev in drain_deferred_ws_fills(broker, req.symbol, req.side):
                broker._emit_event(ev)
