"""KIS overseas futures order submission / cancellation helpers."""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from v4.adapters.common._broker_common import emit_order_event, make_reject_event
from v4.adapters.common._futures_ledger import round_futures_tick
from v4.adapters.kis.us_futures.orders import (
    PATH_ORDER,
    PATH_RVSECNCL,
    TR_CANCEL,
    TR_ORDER,
    build_cancel_payload,
    build_order_payload,
)
from v4.core.models import OrderEvent, OrderRequest, OrderSide, OrderStatus, OrderType

logger = logging.getLogger("korea_market.v4.adapters.kis.us_futures.orders_exec")
KST = ZoneInfo("Asia/Seoul")


def _cano(broker: Any) -> str:
    return str(getattr(broker.client.creds, "account_no", "") or "")


def _prdt(broker: Any) -> str:
    return str(getattr(broker.client.creds, "account_prdt_cd", "") or "08")


async def _poll_fill(broker: Any, odno: str) -> tuple[float, int] | None:
    for _ in range(6):
        rows = await broker.client.inquire_daily_fills()
        total_qty = 0
        weighted = 0.0
        for r in rows:
            if str(r.get("odno") or r.get("ODNO") or r.get("ord_no") or "").strip() != odno:
                continue
            px = float(r.get("fm_ccld_pric") or r.get("ccld_pric") or r.get("avg_pric") or r.get("FM_CCLD_PRIC") or r.get("CCLD_PRIC") or r.get("AVG_PRIC") or 0)
            qty = int(float(r.get("fm_ccld_qty") or r.get("ccld_qty") or r.get("tot_ccld_qty") or 0))
            if px > 0.0 and qty > 0:
                total_qty += qty
                weighted += px * qty
        if total_qty > 0:
            return (weighted / total_qty), total_qty
        ord_rows = await broker.client.inquire_daily_orders(open_only=False)
        for r in ord_rows:
            if str(r.get("odno") or r.get("ODNO") or "").strip() == odno:
                ccld_q = int(float(r.get("tot_ccld_qty") or r.get("fm_ccld_qty") or r.get("CCLD_QTY") or 0))
                rem_q = int(float(r.get("nccs_qty") or r.get("NCCS_QTY") or 0))
                if ccld_q == 0 and rem_q == 0:
                    return 0.0, 0
                if ccld_q > 0:
                    px = float(r.get("avg_pric") or r.get("fm_ccld_pric") or r.get("ccld_pric") or 0)
                    if px > 0.0:
                        return px, ccld_q
        await broker.clock.sleep(0.25)
    return None


async def _unpaid_delta(broker: Any, req: OrderRequest, pre_qty: int) -> tuple[float, int] | None:
    try:
        post_rows = await broker.client.inquire_unpaid()
    except Exception:
        return None
    sym_rows = [r for r in post_rows if str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip() == req.symbol]
    post_qty = sum(int(float(r.get("ustl_qty") or r.get("USTL_QTY") or 0)) for r in sym_rows)
    delta = (post_qty - pre_qty) if req.is_entry else (pre_qty - post_qty)
    if delta <= 0:
        return None
    raw_est = None
    if sym_rows:
        last = sym_rows[-1]
        keys = ("pchs_avg_pric", "PCHS_AVG_PRIC", "avg_pric", "AVG_PRIC", "now_pric", "NOW_PRIC") if (req.is_entry and not req.reduce_only) else ("now_pric", "NOW_PRIC")
        for pk in keys:
            if last.get(pk) not in (None, ""):
                raw_est = last.get(pk)
                break
    try:
        est_px = float(raw_est or 0.0)
    except (TypeError, ValueError):
        est_px = 0.0
    if est_px <= 0.0:
        est_px = float(req.price or broker._latest_prices.get(req.symbol, 0.0) or 0.0)


async def submit_order_for_broker(broker: Any, req: OrderRequest) -> OrderEvent:
    oid = req.client_order_id or f"kis_fut_{broker._order_seq}"
    broker._order_seq += 1
    dt = req.created_at or broker.clock.now()
    if broker._killed and not req.reduce_only:
        ev = make_reject_event(req, dt, "REJECTED_KILL_SWITCH_ACTIVE", order_id=oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev
    payload = build_order_payload(_cano(broker), _prdt(broker), req)
    if broker.dry_run:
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
                broker._order_dates[oid] = datetime.now(KST).strftime("%Y%m%d")
            emit_order_event(broker._callbacks, ev, logger)
            return ev
        ref_px = float(req.price or broker._latest_prices.get(req.symbol, 0.0))
        slip = 0.25 if req.side == OrderSide.BUY else -0.25
        fill_px = round_futures_tick(ref_px + slip, tick_size=0.25, side=req.side.value)
        return broker._apply_local_fill(oid, req, fill_px, dt)

    pre_unpaid_qty = -1
    if req.order_type == OrderType.MARKET:
        try:
            pre_rows = await broker.client.inquire_unpaid()
            pre_unpaid_qty = sum(int(float(r.get("ustl_qty") or r.get("USTL_QTY") or 0)) for r in pre_rows if str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip() == req.symbol)
        except Exception:
            pre_unpaid_qty = -1

    data = await broker.client.rest.request_json("POST", PATH_ORDER, tr_id=TR_ORDER, json_body=payload, raise_on_error_http=True)
    if str(data.get("rt_cd", "")) != "0":
        ev = make_reject_event(req, dt, f"KIS_REJECT:{data.get('msg_cd')}:{data.get('msg1')}", order_id=oid)
        emit_order_event(broker._callbacks, ev, logger)
        return ev
    out = data.get("output") or {}
    odno = str(out.get("ODNO") or out.get("odno") or oid).strip()
    ord_dt = str(out.get("ORD_DT") or out.get("ord_dt") or "").strip() or datetime.now(KST).strftime("%Y%m%d")
    with broker._lock:
        broker._order_dates[odno] = ord_dt

    if req.order_type == OrderType.MARKET:
        hit = await _poll_fill(broker, odno)
        if hit is not None:
            fill_px, fill_qty = hit
            if fill_qty <= 0 or fill_px <= 0.0:
                ev = make_reject_event(req, dt, f"IOC_UNFILLED:{odno}", order_id=odno)
                emit_order_event(broker._callbacks, ev, logger)
                return ev
            return broker._apply_local_fill(odno, req, fill_px, dt, fill_qty=fill_qty)
        if pre_unpaid_qty >= 0:
            delta = await _unpaid_delta(broker, req, pre_unpaid_qty)
            if delta is not None:
                fill_px, fill_qty = delta
                return broker._apply_local_fill(odno, req, fill_px, dt, fill_qty=min(req.quantity, fill_qty))
        logger.critical("OTFM3122R/OTFM3120R/OTFM1412R could not verify fill for MARKET ODNO=%s; rejecting instead of fabricating fill!", odno)
        ev = make_reject_event(req, dt, f"FILL_UNVERIFIED:{odno}", order_id=odno)
        emit_order_event(broker._callbacks, ev, logger)
        return ev

    ev = OrderEvent(
        order_id=odno, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
        unfilled_quantity=req.quantity, requested_price=float(req.stop_price or req.price or 0.0),
        requested_quantity=req.quantity, dt=dt, submitted_at=dt,
        tag=req.tag, strategy_id=req.strategy_id, is_entry=req.is_entry, reduce_only=req.reduce_only,
    )
    with broker._lock:
        broker._pending_orders[odno] = ev
    emit_order_event(broker._callbacks, ev, logger)
    return ev


async def cancel_order_for_broker(broker: Any, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
    if broker.dry_run:
        with broker._lock:
            removed = broker._pending_orders.pop(order_id, None) is not None
        return removed
    ord_dt = broker._order_dates.get(order_id) or datetime.now(KST).strftime("%Y%m%d")
    payload = build_cancel_payload(_cano(broker), _prdt(broker), ord_dt, order_id, symbol, int(qty or 1), mode="CANCEL")
    data = await broker.client.rest.request_json("POST", PATH_RVSECNCL, tr_id=TR_CANCEL, json_body=payload, raise_on_error_http=True)
    ok = str(data.get("rt_cd", "")) == "0"
    if not ok:
        try:
            rows = await broker.client.inquire_daily_orders(open_only=True)
        except Exception:
            rows = []
        for r in rows:
            if str(r.get("odno") or r.get("ODNO") or "").strip() == order_id:
                r_dt = str(r.get("ord_dt") or r.get("ORD_DT") or "").strip()
                if r_dt and r_dt != ord_dt:
                    broker._order_dates[order_id] = r_dt
                    retry = build_cancel_payload(_cano(broker), _prdt(broker), r_dt, order_id, symbol, int(qty or 1), mode="CANCEL")
                    data2 = await broker.client.rest.request_json("POST", PATH_RVSECNCL, tr_id=TR_CANCEL, json_body=retry, raise_on_error_http=True)
                    ok = str(data2.get("rt_cd", "")) == "0"
                break
    if ok:
        with broker._lock:
            broker._pending_orders.pop(order_id, None)
    return ok
