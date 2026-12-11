"""Direction-Neutral Shared Broker Ledger & MTM Helpers (`v4/adapters/common/`)."""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Dict, Iterable, Optional, Tuple

from v4.core.models import (
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    TradeRecord,
)
from v4.core.ports import ExecutionCallback


def emit_order_event(
    listeners: Iterable[ExecutionCallback],
    ev: OrderEvent,
    logger: logging.Logger,
) -> None:
    for cb in listeners:
        try:
            res = cb(ev)
            if asyncio.iscoroutine(res):
                asyncio.get_running_loop().create_task(res)
        except Exception as exc:
            logger.error("Execution callback error: %s", exc, exc_info=True)


def update_position_mtm(
    positions: Dict[str, Position],
    symbol: str,
    price: float,
    *,
    high: Optional[float] = None,
    low: Optional[float] = None,
) -> None:
    pos = positions.get(symbol)
    if pos is None:
        return
    hi = price if high is None else high
    lo = price if low is None else low
    pos.current_price = price
    if hi > pos.high_water_mark:
        pos.high_water_mark = hi
    if pos.low_water_mark <= 0.0 or lo < pos.low_water_mark:
        pos.low_water_mark = lo


def make_reject_event(
    req: OrderRequest,
    dt: datetime,
    reason: str,
    *,
    order_id: str = "",
    requested_price: Optional[float] = None,
) -> OrderEvent:
    px = float(req.price or 0.0) if requested_price is None else float(requested_price)
    return OrderEvent(
        order_id=order_id or req.client_order_id,
        symbol=req.symbol,
        side=req.side,
        status=OrderStatus.REJECTED,
        requested_price=px,
        requested_quantity=req.quantity,
        dt=dt,
        submitted_at=dt,
        client_order_id=req.client_order_id,
        message=reason,
        tag=req.tag,
        strategy_id=req.strategy_id,
        is_entry=req.is_entry,
        reduce_only=req.reduce_only,
    )


def compute_close_net_pnl(
    avg_price: float,
    exec_price: float,
    qty: int,
    commission_rate: float,
    tax_rate: float,
    *,
    direction: int = 1,
    contract_multiplier: float = 1.0,
) -> Tuple[float, float, float, float]:
    exit_amt = exec_price * qty * contract_multiplier
    entry_amt = avg_price * qty * contract_multiplier
    commission = exit_amt * commission_rate
    tax = exit_amt * tax_rate
    entry_comm = entry_amt * commission_rate
    gross_pnl = direction * (exec_price - avg_price) * qty * contract_multiplier
    net_pnl = gross_pnl - commission - tax - entry_comm
    return gross_pnl, commission, tax, net_pnl


def compute_sell_net_pnl(
    avg_price: float, exec_price: float, qty: int, commission_rate: float, tax_rate: float
) -> Tuple[float, float, float, float]:
    return compute_close_net_pnl(avg_price, exec_price, qty, commission_rate, tax_rate, direction=1)


def apply_position_fill(
    positions: Dict[str, Position],
    symbol: str,
    qty: int,
    price: float,
    dt: datetime,
    *,
    direction: int = 1,
    strategy_id: str = "",
    asset_class: str = "KR_EQUITY",
    venue: str = "KRX",
    contract_multiplier: float = 1.0,
) -> Position:
    pos = positions.get(symbol)
    if pos is None:
        pos = Position(
            symbol=symbol, quantity=qty, avg_price=price, current_price=price,
            high_water_mark=price, low_water_mark=price, entry_dt=dt,
            strategy_id=strategy_id, asset_class=asset_class, venue=venue,
            contract_multiplier=contract_multiplier, direction=direction,
        )
        positions[symbol] = pos
        return pos
    tot_qty = pos.quantity + qty
    pos.avg_price = ((pos.avg_price * pos.quantity) + (price * qty)) / tot_qty if tot_qty > 0 else price
    pos.quantity = tot_qty
    pos.current_price = price
    pos.high_water_mark = max(pos.high_water_mark, price)
    pos.low_water_mark = min(pos.low_water_mark, price) if pos.low_water_mark > 0.0 else price
    if strategy_id and not pos.strategy_id:
        pos.strategy_id = strategy_id
    return pos


def apply_buy_position(
    positions: Dict[str, Position], symbol: str, qty: int, price: float, dt: datetime,
    *, strategy_id: str = "", asset_class: str = "KR_EQUITY", venue: str = "KRX", contract_multiplier: float = 1.0,
) -> Position:
    return apply_position_fill(
        positions, symbol, qty, price, dt, direction=1,
        strategy_id=strategy_id, asset_class=asset_class, venue=venue, contract_multiplier=contract_multiplier,
    )


def build_close_trade_record(
    trade_id: int,
    pos: Position,
    exit_price: float,
    qty: int,
    exit_dt: datetime,
    commission_rate: float,
    tax_rate: float,
    *,
    side: Optional[str] = None,
    exit_reason: str = "EXIT",
    strategy_id: str = "",
    contract_multiplier: float = 1.0,
    commission_override: Optional[float] = None,
    tax_override: Optional[float] = None,
    entry_commission_override: Optional[float] = None,
) -> Tuple[TradeRecord, float, float, float]:
    gross_pnl, commission, tax, net_pnl = compute_close_net_pnl(
        pos.avg_price, exit_price, qty, commission_rate, tax_rate,
        direction=pos.direction, contract_multiplier=contract_multiplier,
    )
    if commission_override is not None or tax_override is not None or entry_commission_override is not None:
        commission = commission if commission_override is None else float(commission_override)
        tax = tax if tax_override is None else float(tax_override)
        entry_comm = (
            pos.avg_price * qty * contract_multiplier * commission_rate
            if entry_commission_override is None else float(entry_commission_override)
        )
        net_pnl = gross_pnl - commission - tax - entry_comm
    entry_dt = pos.entry_dt or exit_dt
    avg_p = pos.avg_price
    if avg_p > 0.0:
        ret_pct = pos.direction * ((exit_price - avg_p) / avg_p)
        if pos.direction >= 0:
            mfe_pct = (pos.high_water_mark - avg_p) / avg_p
            mae_pct = (pos.low_water_mark - avg_p) / avg_p
        else:
            mfe_pct = (avg_p - pos.low_water_mark) / avg_p if pos.low_water_mark > 0.0 else 0.0
            mae_pct = (avg_p - pos.high_water_mark) / avg_p
    else:
        ret_pct = mfe_pct = mae_pct = 0.0
    record = TradeRecord(
        trade_id=trade_id, symbol=pos.symbol, entry_dt=entry_dt, exit_dt=exit_dt,
        entry_price=avg_p, exit_price=exit_price, quantity=qty,
        side=side or ("BUY" if pos.direction > 0 else "SHORT"),
        gross_pnl=gross_pnl, net_pnl=net_pnl, return_pct=ret_pct,
        holding_seconds=(exit_dt - entry_dt).total_seconds(), exit_reason=exit_reason,
        mfe_pct=mfe_pct, mae_pct=mae_pct,
        strategy_id=strategy_id or pos.strategy_id, asset_class=pos.asset_class,
    )
    return record, commission, tax, net_pnl


def build_sell_trade_record(
    trade_id: int, pos: Position, exit_price: float, qty: int, exit_dt: datetime,
    commission_rate: float, tax_rate: float, *, side: str = "BUY", exit_reason: str = "SELL",
    strategy_id: str = "", contract_multiplier: float = 1.0,
    commission_override: Optional[float] = None, tax_override: Optional[float] = None,
    buy_commission_override: Optional[float] = None,
) -> Tuple[TradeRecord, float, float, float]:
    return build_close_trade_record(
        trade_id, pos, exit_price, qty, exit_dt, commission_rate, tax_rate,
        side=side, exit_reason=exit_reason, strategy_id=strategy_id,
        contract_multiplier=contract_multiplier, commission_override=commission_override,
        tax_override=tax_override, entry_commission_override=buy_commission_override,
    )


def build_fill_event(
    order_id: str, symbol: str, side: OrderSide, status: OrderStatus, price: float,
    delta_qty: int, unfilled_qty: int, cum_qty: int, req_price: float, req_qty: int,
    cum_comm: float, cum_tax: float, cum_pnl: float, dt: datetime, msg: str,
    client_order_id: str = "", tag: str = "", *, strategy_id: str = "",
    is_entry: bool = True, reduce_only: bool = False,
) -> OrderEvent:
    return OrderEvent(
        order_id=order_id, symbol=symbol, side=side, status=status,
        filled_price=price, filled_quantity=delta_qty, unfilled_quantity=unfilled_qty,
        cum_filled_quantity=cum_qty, requested_price=req_price, requested_quantity=req_qty,
        commission=cum_comm, tax=cum_tax, net_pnl=cum_pnl, dt=dt, submitted_at=dt,
        client_order_id=client_order_id, message=msg, tag=tag, strategy_id=strategy_id,
        is_entry=is_entry, reduce_only=reduce_only,
    )
