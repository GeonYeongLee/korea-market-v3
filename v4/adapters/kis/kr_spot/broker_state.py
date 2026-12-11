"""Broker Position, Balance Reconciliation & Order Fill State Helpers (`v4/adapters/kis/kr_spot/broker_state.py`)."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from v4.adapters.common._broker_common import apply_buy_position, build_fill_event, build_sell_trade_record
from v4.adapters.kis.kr_spot._parsers import parse_optional_float, safe_float, safe_int
from v4.core.models import (
    AccountBalance, OrderEvent, OrderRequest, OrderSide, OrderStatus, Position, TradeRecord,
)


def apply_fill_state(
    positions: Dict[str, Position], completed_trades: List[TradeRecord], trade_seq: int,
    latest_balance: Optional[AccountBalance], initial_capital: float,
    commission_rate: float, tax_rate: float, symbol: str, qty: int, price: float,
    side: OrderSide, dt: datetime, exit_reason: str = "", strategy_id: str = "",
) -> Tuple[int, AccountBalance, float, float, float]:
    comm = price * qty * commission_rate
    tax = (price * qty * tax_rate) if side == OrderSide.SELL else 0.0
    net_pnl = 0.0

    if side == OrderSide.BUY:
        apply_buy_position(positions, symbol, qty, price, dt, strategy_id=strategy_id)
    elif side == OrderSide.SELL and symbol in positions:
        pos = positions[symbol]
        sell_qty = min(qty, pos.quantity) if pos.quantity > 0 else qty
        record, comm, tax, net_pnl = build_sell_trade_record(
            trade_seq, pos, price, sell_qty, dt, commission_rate, tax_rate,
            side="BUY", exit_reason=exit_reason or "LIVE_SELL", strategy_id=strategy_id,
        )
        completed_trades.append(record)
        trade_seq += 1
        pos.quantity = max(0, pos.quantity - qty)
        if pos.quantity == 0:
            positions.pop(symbol, None)

    cash = latest_balance.cash if latest_balance is not None else initial_capital
    cash = max(0.0, cash - price * qty - comm) if side == OrderSide.BUY else (cash + price * qty - comm - tax)
    pos_val = sum(p.current_price * p.quantity for p in positions.values())
    balance = AccountBalance(total_equity=cash + pos_val, cash=cash, positions=dict(positions), initial_capital=initial_capital)
    return trade_seq, balance, comm, tax, net_pnl


def reconcile_balance_state(
    positions: Dict[str, Position], bal: Optional[Dict[str, Any]], initial_capital: float, now_dt: datetime,
) -> AccountBalance:
    holdings = (bal or {}).get("holdings", []) or []
    summary = (bal or {}).get("summary", {}) or {}
    cash_val = next((v for k in ("ord_psbl_cash", "prvs_rcdl_excc_amt", "dnca_tot_amt") if (v := parse_optional_float(summary.get(k))) is not None), None)
    cash = cash_val if cash_val is not None else initial_capital
    eq_val = parse_optional_float(summary.get("tot_evlu_amt"))
    equity = eq_val if eq_val is not None else cash

    seen: set[str] = set()
    for item in holdings:
        qty = safe_int(item.get("hldg_qty") or item.get("hld_qty"))
        code = str(item.get("pdno") or "").strip()
        if not code or qty <= 0:
            continue
        seen.add(code)
        avg_p = safe_float(item.get("pchs_avg_pric"))
        cur_p = safe_float(item.get("prpr")) or avg_p
        if code in positions:
            pos = positions[code]
            pos.quantity, pos.avg_price, pos.current_price = qty, avg_p, cur_p
            pos.high_water_mark = max(pos.high_water_mark, cur_p)
            pos.low_water_mark = min(pos.low_water_mark, cur_p) if pos.low_water_mark > 0.0 else cur_p
        else:
            positions[code] = Position(
                symbol=code, quantity=qty, avg_price=avg_p, current_price=cur_p,
                high_water_mark=cur_p, low_water_mark=cur_p, entry_dt=now_dt,
            )

    for code in list(positions.keys()):
        if code not in seen:
            positions.pop(code, None)

    return AccountBalance(total_equity=equity, cash=cash, positions=dict(positions), initial_capital=initial_capital)


def reconcile_submit_ack(
    broker: Any, req: OrderRequest, odno: str, org_no: str, p2_qty: int,
    p2_px: float, req_px: float, resp_msg: str, now_dt: datetime,
) -> Tuple[OrderEvent, bool]:
    with broker._lock:
        broker._order_req_qty[odno] = req.quantity
        broker._order_symbols[odno] = req.symbol
        broker._order_sides[odno] = req.side
        broker._order_is_entry[odno] = req.is_entry
        broker._order_reduce_only[odno] = req.reduce_only
        if req.tag:
            broker._order_tags[odno] = req.tag
        if req.strategy_id:
            broker._order_strategy_ids[odno] = req.strategy_id
        if org_no:
            broker._order_org_no[odno] = org_no
        prev_cum = broker._order_cum_filled.get(odno, 0)
        deferred = broker._deferred_ws_fills.pop(odno, None)
        early_st = broker._early_ws_emitted.pop(odno, None)
        applied_p2 = min(p2_qty - prev_cum, max(0, req.quantity - prev_cum)) if (p2_qty > prev_cum and p2_px > 0.0) else 0
        if applied_p2 > 0:
            broker._record_fill_delta(odno, req.symbol, applied_p2, p2_px, req.side, now_dt)

        cum_q = broker._order_cum_filled.get(odno, 0)
        if cum_q <= 0:
            ev = OrderEvent(
                order_id=odno, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
                unfilled_quantity=req.quantity, requested_price=req_px, requested_quantity=req.quantity,
                dt=now_dt, submitted_at=now_dt, client_order_id=req.client_order_id,
                message=resp_msg or "PENDING", tag=req.tag, strategy_id=req.strategy_id,
                is_entry=req.is_entry, reduce_only=req.reduce_only,
            )
            broker._pending_orders[odno] = ev
            return ev, True

        rem = max(0, req.quantity - cum_q)
        status = OrderStatus.FILLED if rem == 0 else OrderStatus.PARTIALLY_FILLED
        notional = broker._order_cum_notional.get(odno, 0.0)
        avg_px = (notional / cum_q) if notional > 0.0 else p2_px
        should_emit = bool(deferred) or applied_p2 > 0 or (status == OrderStatus.PARTIALLY_FILLED and early_st != OrderStatus.PARTIALLY_FILLED)
        ev_qty = cum_q if (deferred or applied_p2 == 0) else applied_p2
        msg = "PHASE2_VERIFIED_FILL" if applied_p2 > 0 else ("PHASE2_ALREADY_FILLED" if (p2_qty > 0 and not should_emit) else ("WS_EARLY_FILLED" if rem == 0 else "WS_EARLY_PARTIAL_FILL"))
        ev = build_fill_event(
            odno, req.symbol, req.side, status, avg_px, ev_qty, rem, cum_q, req_px, req.quantity,
            broker._order_cum_comm.get(odno, 0.0), broker._order_cum_tax.get(odno, 0.0),
            broker._order_cum_pnl.get(odno, 0.0), now_dt, msg, req.client_order_id, req.tag,
            strategy_id=req.strategy_id, is_entry=req.is_entry, reduce_only=req.reduce_only,
        )
        if status == OrderStatus.PARTIALLY_FILLED:
            broker._pending_orders[odno] = ev
        else:
            broker._pending_orders.pop(odno, None)
        return ev, should_emit


def promote_deferred_ws_fill(broker: Any, req: OrderRequest, rounded_price: int, now_dt: datetime) -> Optional[OrderEvent]:
    with broker._lock:
        odno = next((k for k, v in broker._deferred_ws_fills.items() if v[0] == req.symbol and v[1] == req.side), None)
        if odno is None:
            return None
        sym, side, ws_dt = broker._deferred_ws_fills.pop(odno)
        cum_q = broker._order_cum_filled.get(odno, 0)
        if cum_q <= 0:
            return None
        broker._order_req_qty[odno], broker._order_symbols[odno], broker._order_sides[odno] = req.quantity, req.symbol, req.side
        broker._order_is_entry[odno], broker._order_reduce_only[odno] = req.is_entry, req.reduce_only
        if req.tag:
            broker._order_tags[odno] = req.tag
        if req.strategy_id:
            broker._order_strategy_ids[odno] = req.strategy_id
        rem = max(0, req.quantity - cum_q)
        status = OrderStatus.FILLED if rem == 0 else OrderStatus.PARTIALLY_FILLED
        avg_px = broker._order_cum_notional.get(odno, 0.0) / cum_q
        req_px = float(rounded_price or req.price or 0.0)
        ev = build_fill_event(
            odno, sym, side, status, avg_px, cum_q, rem, cum_q, req_px, req.quantity,
            broker._order_cum_comm.get(odno, 0.0), broker._order_cum_tax.get(odno, 0.0),
            broker._order_cum_pnl.get(odno, 0.0), ws_dt or now_dt,
            "WS_FILL_OVERRIDED_REST_REJECT", req.client_order_id, req.tag,
            strategy_id=req.strategy_id, is_entry=req.is_entry, reduce_only=req.reduce_only,
        )
        if status == OrderStatus.PARTIALLY_FILLED:
            broker._pending_orders[odno] = ev
        else:
            broker._pending_orders.pop(odno, None)
        return ev


def drain_deferred_ws_fills(broker: Any, symbol: str, side: OrderSide) -> List[OrderEvent]:
    to_emit: List[OrderEvent] = []
    with broker._lock:
        keys = [k for k, v in broker._deferred_ws_fills.items() if v[0] == symbol and v[1] == side]
        for odno in keys:
            sym, s, dt = broker._deferred_ws_fills.pop(odno)
            cum_q = broker._order_cum_filled.get(odno, 0)
            if cum_q <= 0:
                continue
            avg_px = broker._order_cum_notional.get(odno, 0.0) / cum_q
            broker._early_ws_emitted[odno] = OrderStatus.FILLED
            to_emit.append(
                build_fill_event(
                    odno, sym, s, OrderStatus.FILLED, avg_px, cum_q, 0, cum_q, avg_px, cum_q,
                    broker._order_cum_comm.get(odno, 0.0), broker._order_cum_tax.get(odno, 0.0),
                    broker._order_cum_pnl.get(odno, 0.0), dt, "WS_EXECUTION_FILLED",
                    tag=broker._order_tags.get(odno, ""),
                    strategy_id=broker._order_strategy_ids.get(odno, ""),
                    is_entry=broker._order_is_entry.get(odno, s == OrderSide.BUY),
                    reduce_only=broker._order_reduce_only.get(odno, s == OrderSide.SELL),
                )
            )
    return to_emit


def reconcile_cancel_ccld(
    broker: Any, order_id: str, sym: str, side: OrderSide, req_qty: int,
    info: Dict[str, Any], now_dt: datetime,
) -> Tuple[Optional[OrderEvent], Optional[Tuple[str, int]]]:
    fq, fp, rmn = info["filled_qty"], info["filled_price"], info["rmn_qty"]
    if fq > 0 and fp > 0.0:
        is_open = rmn is not None and rmn > 0
        ev_fill: Optional[OrderEvent] = None
        cancel_info: Optional[Tuple[str, int]] = None
        with broker._lock:
            cur_req_qty = broker._order_req_qty.get(order_id, req_qty)
            is_ent = broker._order_is_entry.get(order_id, side == OrderSide.BUY)
            red_on = broker._order_reduce_only.get(order_id, side == OrderSide.SELL)
            sid = broker._order_strategy_ids.get(order_id, "")
            tag = broker._order_tags.get(order_id, "")
            delta = max(0, fq - broker._order_cum_filled.get(order_id, 0))
            if delta > 0:
                cum_q, cum_c, cum_t, cum_pnl = broker._record_fill_delta(order_id, sym, delta, fp, side, now_dt)
                st = OrderStatus.PARTIALLY_FILLED if is_open else OrderStatus.FILLED
                ev_fill = build_fill_event(
                    order_id, sym, side, st, fp, delta, rmn or 0, cum_q, fp,
                    cur_req_qty or (cum_q + (rmn or 0)), cum_c, cum_t, cum_pnl,
                    now_dt, "FILLED_ON_CANCEL_REJECT", tag=tag, strategy_id=sid, is_entry=is_ent, reduce_only=red_on,
                )
            if is_open and ev_fill is not None:
                broker._pending_orders[order_id] = ev_fill
            elif not is_open:
                broker._pending_orders.pop(order_id, None)
                if ev_fill is None:
                    if fq >= cur_req_qty > 0 and order_id not in broker._filled_emitted:
                        ev_fill = build_fill_event(
                            order_id, sym, side, OrderStatus.FILLED, fp, 0, 0, fq, fp, cur_req_qty,
                            broker._order_cum_comm.get(order_id, 0.0), broker._order_cum_tax.get(order_id, 0.0),
                            broker._order_cum_pnl.get(order_id, 0.0), now_dt, "FILLED_ON_CANCEL_REJECT",
                            tag=tag, strategy_id=sid, is_entry=is_ent, reduce_only=red_on,
                        )
                    elif fq < cur_req_qty or cur_req_qty == 0:
                        cancel_info = ("CANCELLED_PARTIAL_CONFIRMED_BY_CCLD", fq)
        return ev_fill, cancel_info
    if rmn == 0 and fq == 0:
        return None, ("CANCELLED_CONFIRMED_BY_CCLD", 0)
    return None, None


def apply_ws_execution_notice(broker: Any, notice: Dict[str, Any], now_dt: datetime) -> Optional[OrderEvent]:
    odno = str(notice.get("order_no", "")).strip()
    sym = str(notice.get("symbol", "")).strip()
    side = OrderSide.BUY if str(notice.get("side", "BUY")).upper() == "BUY" else OrderSide.SELL
    qty, px = safe_int(notice.get("qty")), safe_float(notice.get("price"))
    if not sym or qty <= 0 or px <= 0.0:
        return None
    with broker._lock:
        if odno:
            broker._order_symbols.setdefault(odno, sym)
            broker._order_sides.setdefault(odno, side)
            if hasattr(broker, "_restore_intent_for_order"):
                broker._restore_intent_for_order(odno)
        req_qty, prev_cum = broker._order_req_qty.get(odno, 0), broker._order_cum_filled.get(odno, 0)
        delta = min(qty, max(0, req_qty - prev_cum)) if req_qty > 0 else qty
        if delta <= 0:
            return None
        cum_q, cum_c, cum_t, cum_pnl = broker._record_fill_delta(odno, sym, delta, px, side, now_dt)
        if req_qty <= 0 and odno and broker._inflight_submits.get((sym, side), 0) > 0:
            broker._deferred_ws_fills[odno] = (sym, side, now_dt)
            return None
        pend = broker._pending_orders.get(odno)
        rem = max(0, req_qty - cum_q) if req_qty > 0 else (max(0, pend.unfilled_quantity - delta) if pend is not None else 0)
        if pend is not None:
            pend.unfilled_quantity, pend.cum_filled_quantity = rem, cum_q
            if rem == 0:
                broker._pending_orders.pop(odno, None)
        status = OrderStatus.PARTIALLY_FILLED if rem > 0 else OrderStatus.FILLED
        if req_qty <= 0 and odno:
            broker._early_ws_emitted[odno] = status
        tag = broker._order_tags.get(odno, "")
        sid = broker._order_strategy_ids.get(odno, "")
        is_ent = broker._order_is_entry.get(odno, side == OrderSide.BUY)
        red_on = broker._order_reduce_only.get(odno, side == OrderSide.SELL)
    return build_fill_event(
        odno, sym, side, status, px, delta, rem, cum_q, px, req_qty or cum_q,
        cum_c, cum_t, cum_pnl, now_dt, f"WS_EXECUTION_{status.value}",
        tag=tag, strategy_id=sid, is_entry=is_ent, reduce_only=red_on,
    )
