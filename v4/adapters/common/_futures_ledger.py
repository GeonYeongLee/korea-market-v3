"""
Shared CME Futures Local Ledger & MTM Helpers (`v4/adapters/_futures_ledger.py`).

Eliminates duplicate position/PnL/MTM accounting across `MockFuturesBrokerAdapter`
and `IbkrFuturesBrokerAdapter` while enforcing discrete NQ/MNQ specs and reduce-only safety.
"""
from __future__ import annotations

from datetime import datetime

from v4.adapters.common._broker_common import update_position_mtm
from v4.core.assets import (
    MNQ_COMM_SIDE,
    MNQ_POINT_VALUE,
    NQ_COMM_SIDE,
    NQ_POINT_VALUE,
    FuturesContractSpec,
)
from v4.core.models import (
    AccountBalance,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    TradeRecord,
)

__all__ = [
    "MNQ_COMM_SIDE",
    "MNQ_POINT_VALUE",
    "NQ_COMM_SIDE",
    "NQ_POINT_VALUE",
    "FuturesContractSpec",
    "apply_futures_fill",
    "cme_contract_spec",
    "compute_futures_balance",
    "round_futures_tick",
    "update_futures_mtm",
]


def round_futures_tick(
    price: float, tick_size: float = 0.25, side: str = "BUY", round_mode: str | None = None
) -> float:
    from v4.core.assets import RoundingMode
    from v4.core.rules.cme_futures import FixedTickFuturesMarketRules

    mode = RoundingMode.ADVERSE if round_mode is None else RoundingMode(round_mode.upper())
    return FixedTickFuturesMarketRules(tick_size_val=float(tick_size)).round_price(
        float(price), side=side, mode=mode
    )


def cme_contract_spec(symbol: str, contract_spec: FuturesContractSpec | None = None) -> tuple[float, float]:
    """Returns `(point_value, commission_per_side)`, stripping any `strategy_id:` prefix."""
    base = symbol.rsplit(":", 1)[-1].strip().upper()
    if contract_spec is not None:
        if contract_spec.micro_root and base.startswith(contract_spec.micro_root.upper()):
            return contract_spec.micro_multiplier, contract_spec.micro_commission_side
        return contract_spec.primary_multiplier, contract_spec.primary_commission_side
    if base.startswith("MNQ"):
        return MNQ_POINT_VALUE, MNQ_COMM_SIDE
    return NQ_POINT_VALUE, NQ_COMM_SIDE


def update_futures_mtm(
    positions: dict[str, Position],
    latest_prices: dict[str, float],
    symbol: str,
    price: float,
    high: float | None = None,
    low: float | None = None,
    contract_spec: FuturesContractSpec | None = None,
) -> None:
    """Updates mark-to-market price for `symbol` and contract-month-qualified legs."""
    latest_prices[symbol] = price
    update_position_mtm(positions, symbol, price, high=high, low=low)
    roots: list[str] = ["NQ", "MNQ"]
    if contract_spec is not None:
        roots = [contract_spec.primary_root.upper()]
        if contract_spec.micro_root:
            roots.append(contract_spec.micro_root.upper())
    if symbol.upper() in roots:
        for pos_sym in list(positions.keys()):
            if pos_sym != symbol and pos_sym.upper().startswith(tuple(roots)):
                latest_prices[pos_sym] = price
                update_position_mtm(positions, pos_sym, price, high=high, low=low)


def compute_futures_balance(
    cash: float,
    initial_capital: float,
    positions: dict[str, Position],
) -> AccountBalance:
    unrealized = sum(
        p.direction * (p.current_price - p.avg_price) * p.quantity * p.contract_multiplier
        for p in positions.values()
    )
    return AccountBalance(
        total_equity=cash + unrealized,
        cash=cash,
        positions=dict(positions),
        initial_capital=initial_capital,
    )


def apply_futures_fill(
    positions: dict[str, Position],
    completed_trades: list[TradeRecord],
    cash: float,
    realized_pnl: float,
    trade_seq: int,
    order_id: str,
    req: OrderRequest,
    fill_px: float,
    dt: datetime,
    fill_qty: int | None = None,
    contract_spec: FuturesContractSpec | None = None,
) -> tuple[OrderEvent, float, float, int]:
    """
    Applies a verified futures fill against `positions` cleanly.
    Returns `(OrderEvent, new_cash, new_realized_pnl, new_trade_seq)`.
    """
    pv, comm_side = cme_contract_spec(req.symbol, contract_spec=contract_spec)
    asset_cls = req.asset_class or (contract_spec.asset_class if contract_spec is not None else "US_FUTURE")
    venue = contract_spec.venue if contract_spec is not None else "CME"
    exec_qty = int(fill_qty if fill_qty is not None and fill_qty > 0 else req.quantity)
    req_dir = 1 if req.side == OrderSide.BUY else -1
    pos = positions.get(req.symbol)

    if pos is not None and pos.direction != req_dir:
        close_qty = min(exec_qty, pos.quantity)
        exit_comm = comm_side * close_qty
        entry_comm = comm_side * close_qty
        gross_pnl = pos.direction * (fill_px - pos.avg_price) * close_qty * pos.contract_multiplier
        net_pnl = gross_pnl - exit_comm - entry_comm
        new_cash = cash + gross_pnl - exit_comm
        new_realized = realized_pnl + net_pnl
        completed_trades.append(TradeRecord(
            trade_id=trade_seq,
            symbol=req.symbol,
            entry_dt=pos.entry_dt or dt,
            exit_dt=dt,
            entry_price=pos.avg_price,
            exit_price=fill_px,
            quantity=close_qty,
            side="LONG" if pos.direction == 1 else "SHORT",
            gross_pnl=gross_pnl,
            net_pnl=net_pnl,
            return_pct=pos.direction * ((fill_px - pos.avg_price) / pos.avg_price) if pos.avg_price > 0 else 0.0,
            holding_seconds=(dt - (pos.entry_dt or dt)).total_seconds(),
            exit_reason=req.tag or "EXIT",
            strategy_id=req.strategy_id or pos.strategy_id,
            asset_class=pos.asset_class or asset_cls,
        ))
        trade_seq += 1
        pos.quantity -= close_qty
        if pos.quantity <= 0:
            positions.pop(req.symbol, None)
        ev = OrderEvent(
            order_id=order_id, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
            filled_price=fill_px, filled_quantity=close_qty, unfilled_quantity=0,
            cum_filled_quantity=close_qty, requested_price=float(req.price or fill_px),
            requested_quantity=req.quantity, dt=dt, submitted_at=dt,
            commission=exit_comm, net_pnl=net_pnl, tag=req.tag, strategy_id=req.strategy_id,
        )
        return ev, new_cash, new_realized, trade_seq

    if req.reduce_only or not req.is_entry:
        # Closing an untracked remote position must NEVER spawn a phantom local Position.
        exit_comm = comm_side * exec_qty
        new_cash = cash - exit_comm
        new_realized = realized_pnl - exit_comm
        ev = OrderEvent(
            order_id=order_id, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
            filled_price=fill_px, filled_quantity=exec_qty, unfilled_quantity=0,
            cum_filled_quantity=exec_qty, requested_price=float(req.price or fill_px),
            requested_quantity=req.quantity, dt=dt, submitted_at=dt,
            commission=exit_comm, net_pnl=-exit_comm, tag=req.tag, strategy_id=req.strategy_id,
        )
        return ev, new_cash, new_realized, trade_seq

    entry_comm = comm_side * exec_qty
    new_cash = cash - entry_comm
    if pos is not None and pos.direction == req_dir:
        tot_qty = pos.quantity + exec_qty
        pos.avg_price = ((pos.avg_price * pos.quantity) + (fill_px * exec_qty)) / tot_qty if tot_qty > 0 else fill_px
        pos.quantity = tot_qty
        pos.current_price = fill_px
        pos.high_water_mark = max(pos.high_water_mark, fill_px)
        pos.low_water_mark = min(pos.low_water_mark, fill_px) if pos.low_water_mark > 0.0 else fill_px
        if req.strategy_id and not pos.strategy_id:
            pos.strategy_id = req.strategy_id
    else:
        positions[req.symbol] = Position(
            symbol=req.symbol, quantity=exec_qty, avg_price=fill_px,
            current_price=fill_px, high_water_mark=fill_px, low_water_mark=fill_px,
            entry_dt=dt, strategy_id=req.strategy_id, asset_class=asset_cls,
            venue=venue, contract_multiplier=pv, direction=req_dir,
        )
    ev = OrderEvent(
        order_id=order_id, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
        filled_price=fill_px, filled_quantity=exec_qty, unfilled_quantity=0,
        cum_filled_quantity=exec_qty, requested_price=float(req.price or fill_px),
        requested_quantity=req.quantity, dt=dt, submitted_at=dt,
        commission=entry_comm, net_pnl=0.0, tag=req.tag, strategy_id=req.strategy_id,
    )
    return ev, new_cash, realized_pnl, trade_seq
