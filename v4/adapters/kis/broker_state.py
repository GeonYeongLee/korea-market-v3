"""
Broker Position, Balance Reconciliation & Order Fill State Helpers for Korea Market v4.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from v4.adapters._broker_common import apply_buy_position, build_fill_event, build_sell_trade_record
from v4.adapters.kis._parsers import parse_optional_float, safe_float, safe_int
from v4.models import (
    AccountBalance,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    TradeRecord,
)


def apply_fill_state(
    positions: dict[str, Position],
    completed_trades: list[TradeRecord],
    trade_seq: int,
    latest_balance: AccountBalance | None,
    initial_capital: float,
    commission_rate: float,
    tax_rate: float,
    symbol: str,
    qty: int,
    price: float,
    side: OrderSide,
    dt: datetime,
    exit_reason: str = "",
) -> tuple[int, AccountBalance, float, float, float]:
    """Mutates `positions`/`completed_trades` on fill; returns `(trade_seq, balance, comm, tax, net_pnl)`."""
    comm = price * qty * commission_rate
    tax = (price * qty * tax_rate) if side == OrderSide.SELL else 0.0
    net_pnl = 0.0

    if side == OrderSide.BUY:
        apply_buy_position(positions, symbol, qty, price, dt)
    elif side == OrderSide.SELL and symbol in positions:
        pos = positions[symbol]
        sell_qty = min(qty, pos.quantity) if pos.quantity > 0 else qty
        record, comm, tax, net_pnl = build_sell_trade_record(
            trade_seq,
            pos,
            price,
            sell_qty,
            dt,
            commission_rate,
            tax_rate,
            side="BUY",
            exit_reason=exit_reason or "LIVE_SELL",
        )
        completed_trades.append(record)
        trade_seq += 1
        pos.quantity = max(0, pos.quantity - qty)
        if pos.quantity == 0:
            positions.pop(symbol, None)

    cash = latest_balance.cash if latest_balance is not None else initial_capital
    cash = (
        max(0.0, cash - price * qty - comm)
        if side == OrderSide.BUY
        else (cash + price * qty - comm - tax)
    )
    # Carry the KIS max-orderable basis across fills with the same cash rule, so
    # multi-slot sizing stays on the orderable basis until the next _refresh_balance.
    orderable_cash: float | None = None
    if latest_balance is not None and latest_balance.orderable_cash is not None:
        orderable_cash = (
            max(0.0, latest_balance.orderable_cash - price * qty - comm)
            if side == OrderSide.BUY
            else (latest_balance.orderable_cash + price * qty - comm - tax)
        )
    pos_val = sum(p.current_price * p.quantity for p in positions.values())
    balance = AccountBalance(
        total_equity=cash + pos_val,
        cash=cash,
        positions=dict(positions),
        initial_capital=initial_capital,
        orderable_cash=orderable_cash,
    )
    return trade_seq, balance, comm, tax, net_pnl


def reconcile_balance_state(
    positions: dict[str, Position],
    bal: dict[str, Any] | None,
    initial_capital: float,
    now_dt: datetime,
    *,
    orderable_cash: float | None = None,
) -> AccountBalance:
    """
    Reconciles `get_balance()` holdings (`output1`) and cash/equity (`output2`) into `positions`.

    `cash` derivation is unchanged (`ord_psbl_cash` priority, then `dnca_tot_amt`).
    `orderable_cash` is the separate KIS max-orderable sizing basis
    (`nrcvb_buy_amt` preferred, `max_buy_amt` fallback-only); when `None`,
    `AccountBalance.sizing_cash` falls back to `cash`.
    """
    holdings = (bal or {}).get("holdings", []) or []
    summary = (bal or {}).get("summary", {}) or {}

    cash_val = next(
        (
            v
            for k in ("ord_psbl_cash", "dnca_tot_amt")
            if (v := parse_optional_float(summary.get(k))) is not None
        ),
        None,
    )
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
            pos.low_water_mark = (
                min(pos.low_water_mark, cur_p) if pos.low_water_mark > 0.0 else cur_p
            )
        else:
            positions[code] = Position(
                symbol=code,
                quantity=qty,
                avg_price=avg_p,
                current_price=cur_p,
                high_water_mark=cur_p,
                low_water_mark=cur_p,
                entry_dt=now_dt,
            )

    for code in list(positions.keys()):
        if code not in seen:
            positions.pop(code, None)

    return AccountBalance(
        total_equity=equity,
        cash=cash,
        positions=dict(positions),
        initial_capital=initial_capital,
        orderable_cash=orderable_cash,
    )


def reconcile_submit_ack(
    broker: Any,
    req: OrderRequest,
    odno: str,
    org_no: str,
    p2_qty: int,
    p2_px: float,
    req_px: float,
    resp_msg: str,
    now_dt: datetime,
) -> tuple[OrderEvent, bool]:
    """Reconciles a successful REST order ack with Phase-2/WS state; returns `(event, should_emit)`."""
    with broker._lock:
        broker._order_req_qty[odno] = req.quantity
        broker._order_symbols[odno] = req.symbol
        broker._order_sides[odno] = req.side
        if req.tag:
            broker._order_tags[odno] = req.tag
        if req.strategy_id:
            broker._order_strategy_ids[odno] = req.strategy_id
        if org_no:
            broker._order_org_no[odno] = org_no
        prev_cum = broker._order_cum_filled.get(odno, 0)
        deferred = broker._deferred_ws_fills.pop(odno, None)
        early_st = broker._early_ws_emitted.pop(odno, None)
        applied_p2 = (
            min(p2_qty - prev_cum, max(0, req.quantity - prev_cum))
            if (p2_qty > prev_cum and p2_px > 0.0)
            else 0
        )
        if applied_p2 > 0:
            broker._record_fill_delta(odno, req.symbol, applied_p2, p2_px, req.side, now_dt)

        cum_q = broker._order_cum_filled.get(odno, 0)
        if cum_q <= 0:
            ev = OrderEvent(
                order_id=odno,
                symbol=req.symbol,
                side=req.side,
                status=OrderStatus.PENDING,
                unfilled_quantity=req.quantity,
                requested_price=req_px,
                requested_quantity=req.quantity,
                dt=now_dt,
                submitted_at=now_dt,
                client_order_id=req.client_order_id,
                message=resp_msg or "PENDING",
                tag=req.tag,
            )
            broker._pending_orders[odno] = ev
            return ev, True

        rem = max(0, req.quantity - cum_q)
        status = OrderStatus.FILLED if rem == 0 else OrderStatus.PARTIALLY_FILLED
        notional = broker._order_cum_notional.get(odno, 0.0)
        avg_px = (notional / cum_q) if notional > 0.0 else p2_px
        should_emit = (
            bool(deferred)
            or applied_p2 > 0
            or (status == OrderStatus.PARTIALLY_FILLED and early_st != OrderStatus.PARTIALLY_FILLED)
        )
        ev_qty = cum_q if (deferred or applied_p2 == 0) else applied_p2
        if applied_p2 > 0:
            msg = "PHASE2_VERIFIED_FILL"
        elif p2_qty > 0 and not should_emit:
            msg = "PHASE2_ALREADY_FILLED"
        else:
            msg = "WS_EARLY_FILLED" if rem == 0 else "WS_EARLY_PARTIAL_FILL"
        ev = build_fill_event(
            odno,
            req.symbol,
            req.side,
            status,
            price=avg_px,
            delta_qty=ev_qty,
            unfilled_qty=rem,
            cum_qty=cum_q,
            req_price=req_px,
            req_qty=req.quantity,
            cum_comm=broker._order_cum_comm.get(odno, 0.0),
            cum_tax=broker._order_cum_tax.get(odno, 0.0),
            cum_pnl=broker._order_cum_pnl.get(odno, 0.0),
            dt=now_dt,
            msg=msg,
            client_order_id=req.client_order_id,
            tag=req.tag,
        )
        if status == OrderStatus.PARTIALLY_FILLED:
            broker._pending_orders[odno] = ev
        else:
            broker._pending_orders.pop(odno, None)
        return ev, should_emit


def promote_deferred_ws_fill(
    broker: Any, req: OrderRequest, rounded_price: int, now_dt: datetime
) -> OrderEvent | None:
    """Promotes a matching in-flight deferred WS fill when REST returns a non-zero rejection."""
    with broker._lock:
        odno = next(
            (
                k
                for k, v in broker._deferred_ws_fills.items()
                if v[0] == req.symbol and v[1] == req.side
            ),
            None,
        )
        if odno is None:
            return None
        sym, side, ws_dt = broker._deferred_ws_fills.pop(odno)
        cum_q = broker._order_cum_filled.get(odno, 0)
        if cum_q <= 0:
            return None
        broker._order_req_qty[odno] = req.quantity
        broker._order_symbols[odno] = req.symbol
        broker._order_sides[odno] = req.side
        if req.tag:
            broker._order_tags[odno] = req.tag
        if req.strategy_id:
            broker._order_strategy_ids[odno] = req.strategy_id
        rem = max(0, req.quantity - cum_q)
        status = OrderStatus.FILLED if rem == 0 else OrderStatus.PARTIALLY_FILLED
        avg_px = broker._order_cum_notional.get(odno, 0.0) / cum_q
        req_px = float(rounded_price or req.price or 0.0)
        ev = build_fill_event(
            odno,
            sym,
            side,
            status,
            price=avg_px,
            delta_qty=cum_q,
            unfilled_qty=rem,
            cum_qty=cum_q,
            req_price=req_px,
            req_qty=req.quantity,
            cum_comm=broker._order_cum_comm.get(odno, 0.0),
            cum_tax=broker._order_cum_tax.get(odno, 0.0),
            cum_pnl=broker._order_cum_pnl.get(odno, 0.0),
            dt=ws_dt or now_dt,
            msg="WS_FILL_OVERRIDED_REST_REJECT",
            client_order_id=req.client_order_id,
            tag=req.tag,
        )
        if status == OrderStatus.PARTIALLY_FILLED:
            broker._pending_orders[odno] = ev
        else:
            broker._pending_orders.pop(odno, None)
        return ev


def drain_deferred_ws_fills(broker: Any, symbol: str, side: OrderSide) -> list[OrderEvent]:
    """Drains remaining deferred WS fills once no REST submit for `(symbol, side)` is in flight."""
    to_emit: list[OrderEvent] = []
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
                    odno,
                    sym,
                    s,
                    OrderStatus.FILLED,
                    price=avg_px,
                    delta_qty=cum_q,
                    unfilled_qty=0,
                    cum_qty=cum_q,
                    req_price=avg_px,
                    req_qty=cum_q,
                    cum_comm=broker._order_cum_comm.get(odno, 0.0),
                    cum_tax=broker._order_cum_tax.get(odno, 0.0),
                    cum_pnl=broker._order_cum_pnl.get(odno, 0.0),
                    dt=dt,
                    msg="WS_EXECUTION_FILLED",
                    tag=broker._order_tags.get(odno, ""),
                )
            )
    return to_emit


def reconcile_cancel_ccld(
    broker: Any,
    order_id: str,
    sym: str,
    side: OrderSide,
    req_qty: int,
    info: dict[str, Any],
    now_dt: datetime,
) -> tuple[OrderEvent | None, tuple[str, int] | None]:
    """Reconciles cancel rejection against `inquire_daily_ccld`; returns `(fill_ev, cancel_info)`."""
    fq, fp, rmn = info["filled_qty"], info["filled_price"], info["rmn_qty"]
    if fq > 0 and fp > 0.0:
        is_open = rmn is not None and rmn > 0
        ev_fill: OrderEvent | None = None
        cancel_info: tuple[str, int] | None = None
        with broker._lock:
            cur_req_qty = broker._order_req_qty.get(order_id, req_qty)
            delta = max(0, fq - broker._order_cum_filled.get(order_id, 0))
            if delta > 0:
                cum_q, cum_c, cum_t, cum_pnl = broker._record_fill_delta(
                    order_id, sym, delta, fp, side, now_dt
                )
                st = OrderStatus.PARTIALLY_FILLED if is_open else OrderStatus.FILLED
                ev_fill = build_fill_event(
                    order_id,
                    sym,
                    side,
                    st,
                    price=fp,
                    delta_qty=delta,
                    unfilled_qty=rmn or 0,
                    cum_qty=cum_q,
                    req_price=fp,
                    req_qty=cur_req_qty or (cum_q + (rmn or 0)),
                    cum_comm=cum_c,
                    cum_tax=cum_t,
                    cum_pnl=cum_pnl,
                    dt=now_dt,
                    msg="FILLED_ON_CANCEL_REJECT",
                    tag=broker._order_tags.get(order_id, ""),
                )
            if is_open and ev_fill is not None:
                broker._pending_orders[order_id] = ev_fill
            elif not is_open:
                broker._pending_orders.pop(order_id, None)
                if ev_fill is None:
                    if fq >= cur_req_qty > 0:
                        if order_id not in broker._filled_emitted:
                            ev_fill = build_fill_event(
                                order_id,
                                sym,
                                side,
                                OrderStatus.FILLED,
                                price=fp,
                                delta_qty=0,
                                unfilled_qty=0,
                                cum_qty=fq,
                                req_price=fp,
                                req_qty=cur_req_qty,
                                cum_comm=broker._order_cum_comm.get(order_id, 0.0),
                                cum_tax=broker._order_cum_tax.get(order_id, 0.0),
                                cum_pnl=broker._order_cum_pnl.get(order_id, 0.0),
                                dt=now_dt,
                                msg="FILLED_ON_CANCEL_REJECT",
                                tag=broker._order_tags.get(order_id, ""),
                            )
                    else:
                        cancel_info = ("CANCELLED_PARTIAL_CONFIRMED_BY_CCLD", fq)
        return ev_fill, cancel_info
    if rmn == 0 and fq == 0:
        return None, ("CANCELLED_CONFIRMED_BY_CCLD", 0)
    return None, None


def _resolve_notice_dt(exec_time: Any, fallback_dt: datetime) -> datetime:
    """Uses exchange HHMMSS when valid and within 5 minutes of `fallback_dt`."""
    raw = str(exec_time or "").strip()
    if len(raw) in (5, 6) and raw.isdigit():
        hhmmss = raw.zfill(6)
        if hhmmss != "000000":
            try:
                cand = fallback_dt.replace(
                    hour=int(hhmmss[:2]),
                    minute=int(hhmmss[2:4]),
                    second=int(hhmmss[4:6]),
                    microsecond=0,
                )
            except ValueError:
                return fallback_dt
            if abs((cand - fallback_dt).total_seconds()) <= 300.0:
                return cand
    return fallback_dt


def apply_ws_execution_notice(
    broker: Any, notice: dict[str, Any], now_dt: datetime
) -> OrderEvent | None:
    """Processes WS `H0STCNI0`/`H0STCNI9` notice under `broker._lock`; returns event to emit or None."""
    odno = str(notice.get("order_no", "")).strip()
    sym = str(notice.get("symbol", "")).strip()
    side = OrderSide.BUY if str(notice.get("side", "BUY")).upper() == "BUY" else OrderSide.SELL
    qty, px = safe_int(notice.get("qty")), safe_float(notice.get("price"))
    if not sym or qty <= 0 or px <= 0.0:
        return None
    exec_dt = _resolve_notice_dt(notice.get("exec_time"), now_dt)
    with broker._lock:
        if odno:
            broker._order_symbols.setdefault(odno, sym)
            broker._order_sides.setdefault(odno, side)
        req_qty, prev_cum = (
            broker._order_req_qty.get(odno, 0),
            broker._order_cum_filled.get(odno, 0),
        )
        delta = min(qty, max(0, req_qty - prev_cum)) if req_qty > 0 else qty
        if delta <= 0:
            return None
        cum_q, cum_c, cum_t, cum_pnl = broker._record_fill_delta(
            odno, sym, delta, px, side, exec_dt
        )
        if req_qty <= 0 and odno and broker._inflight_submits.get((sym, side), 0) > 0:
            broker._deferred_ws_fills[odno] = (sym, side, exec_dt)
            return None
        pend = broker._pending_orders.get(odno)
        rem = (
            max(0, req_qty - cum_q)
            if req_qty > 0
            else (max(0, pend.unfilled_quantity - delta) if pend is not None else 0)
        )
        if pend is not None:
            pend.unfilled_quantity, pend.cum_filled_quantity = rem, cum_q
            if rem == 0:
                broker._pending_orders.pop(odno, None)
        status = OrderStatus.PARTIALLY_FILLED if rem > 0 else OrderStatus.FILLED
        if req_qty <= 0 and odno:
            broker._early_ws_emitted[odno] = status
        tag = broker._order_tags.get(odno, "")
    return build_fill_event(
        odno,
        sym,
        side,
        status,
        price=px,
        delta_qty=delta,
        unfilled_qty=rem,
        cum_qty=cum_q,
        req_price=px,
        req_qty=req_qty or cum_q,
        cum_comm=cum_c,
        cum_tax=cum_t,
        cum_pnl=cum_pnl,
        dt=exec_dt,
        msg=f"WS_EXECUTION_{status.value}",
        tag=tag,
    )
