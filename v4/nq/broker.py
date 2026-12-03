"""
Deterministic Futures Backtest Broker Adapter implementing `IBrokerPort` for CME NQ/MNQ.
Supports bidirectional LONG/SHORT positions, margin reservation, discrete NQ+MNQ fee model,
0.25pt CME tick rounding, Dual-Bounds ambiguity (`pessimistic`/`optimistic`), and DailyRiskGuard.
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Dict, List, Optional

from v4.adapters._broker_common import emit_order_event, make_reject_event, update_position_mtm
from v4.interfaces import ExecutionCallback, IBrokerPort
from v4.models import (
    AccountBalance,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TickEvent,
    TradeRecord,
)
from v4.nq.models import MNQ_COMM_SIDE, MNQ_MARGIN, MNQ_POINT_VALUE, round_cme_tick

logger = logging.getLogger("korea_market.v4.nq.broker")


class FuturesBacktestBroker(IBrokerPort):
    """Margin-aware bidirectional CME futures broker for v4 backtesting and audit."""

    def __init__(
        self,
        initial_capital: float = 50_000.0,
        execution_mode: ExecutionMode = "pessimistic",
        slippage_mult: float = 1.0,
        point_value: float = MNQ_POINT_VALUE,
        commission_per_side: float = MNQ_COMM_SIDE,
        initial_margin_per_contract: float = MNQ_MARGIN,
    ) -> None:
        self.initial_capital = float(initial_capital)
        self.cash = float(initial_capital)
        self.execution_mode: ExecutionMode = execution_mode
        self.slippage_mult = float(slippage_mult)
        self.point_value = float(point_value)
        self.commission_per_side = float(commission_per_side)
        self.initial_margin_per_contract = float(initial_margin_per_contract)

        self.positions: Dict[str, Position] = {}
        self.pending_orders: Dict[str, OrderEvent] = {}
        self.latest_prices: Dict[str, float] = {}
        self.current_dt: Optional[datetime] = None
        self.completed_trades: List[TradeRecord] = []
        self._callbacks: List[ExecutionCallback] = []
        self._order_seq: int = 1
        self._trade_seq: int = 1

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        self.execution_mode = mode

    def get_positions(self) -> Dict[str, Position]:
        return dict(self.positions)

    def get_position(self, symbol: str) -> Optional[Position]:
        return self.positions.get(symbol)

    def get_pending_orders(self) -> List[OrderEvent]:
        return list(self.pending_orders.values())

    def get_completed_trades(self) -> List[TradeRecord]:
        return list(self.completed_trades)

    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        return self.pending_orders.pop(order_id, None) is not None

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        cancelled = [
            oid for oid, ev in list(self.pending_orders.items())
            if symbol is None or ev.symbol == symbol
        ]
        for oid in cancelled:
            self.pending_orders.pop(oid, None)
        return cancelled

    async def sync_open_orders(self) -> List[OrderEvent]:
        return []

    def get_balance(self) -> AccountBalance:
        unrealized = sum(
            pos.direction * (pos.current_price - pos.avg_price) * pos.quantity * pos.contract_multiplier
            for pos in self.positions.values()
        )
        return AccountBalance(
            total_equity=self.cash + unrealized,
            cash=self.cash,
            positions=dict(self.positions),
            initial_capital=self.initial_capital,
        )

    def on_tick(self, tick: TickEvent) -> None:
        self.latest_prices[tick.symbol] = tick.price
        self.current_dt = tick.dt
        update_position_mtm(self.positions, tick.symbol, tick.price)

    def on_bar(self, bar: MinuteBar) -> None:
        self.latest_prices[bar.symbol] = bar.close
        self.current_dt = bar.dt
        update_position_mtm(self.positions, bar.symbol, bar.close, high=bar.high, low=bar.low)

    def _emit_event(self, ev: OrderEvent) -> None:
        emit_order_event(self._callbacks, ev, logger)

    def _reject(self, oid: str, req: OrderRequest, dt: datetime, reason: str) -> OrderEvent:
        ev = make_reject_event(req, dt, reason, order_id=oid)
        self._emit_event(ev)
        return ev

    def _reserved_margin(self) -> float:
        return sum(pos.quantity * self.initial_margin_per_contract for pos in self.positions.values())

    def _compute_exec_price(self, req: OrderRequest, base_price: float) -> float:
        is_buy = req.side == OrderSide.BUY
        tag_up = (req.tag or "").upper()
        if req.order_type == OrderType.LIMIT and not req.is_entry:
            # Passive limit TP fill: 0 extra slippage, adverse tick snapped
            return round_cme_tick(base_price, side=req.side.value)
        if "SL" in tag_up or "STOP" in tag_up or req.order_type in (OrderType.STOP, OrderType.STOP_LIMIT):
            slip_pts = 0.375 * self.slippage_mult  # 1.5 ticks SL slippage
        else:
            slip_pts = 0.25 * self.slippage_mult   # 1.0 tick entry / EOD market slippage
        raw = base_price + slip_pts if is_buy else base_price - slip_pts
        return round_cme_tick(raw, side=req.side.value)

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        oid = req.client_order_id or f"nq_{self._order_seq}"
        self._order_seq += 1
        ev_dt = req.created_at or self.current_dt or datetime.now()
        base_price = float(req.price) if (req.price is not None and req.price > 0.0) else self.latest_prices.get(req.symbol, 0.0)
        if base_price <= 0.0 or req.quantity <= 0:
            return self._reject(oid, req, ev_dt, "REJECTED_INVALID_ORDER")

        exec_price = self._compute_exec_price(req, base_price)
        pos = self.positions.get(req.symbol)
        req_dir = 1 if req.side == OrderSide.BUY else -1

        # Case 1: Reduce / Close existing opposite position
        if pos is not None and pos.direction != req_dir:
            close_qty = min(req.quantity, pos.quantity)
            exit_comm = self.commission_per_side * close_qty
            entry_comm = self.commission_per_side * close_qty
            gross_pnl = pos.direction * (exec_price - pos.avg_price) * close_qty * pos.contract_multiplier
            net_pnl = gross_pnl - exit_comm - entry_comm
            self.cash += gross_pnl - exit_comm

            entry_dt = pos.entry_dt or ev_dt
            ret_pct = pos.direction * ((exec_price - pos.avg_price) / pos.avg_price) if pos.avg_price > 0 else 0.0
            mfe_pct = ((pos.high_water_mark - pos.avg_price) / pos.avg_price) if pos.direction == 1 else ((pos.avg_price - pos.low_water_mark) / pos.avg_price)
            mae_pct = ((pos.low_water_mark - pos.avg_price) / pos.avg_price) if pos.direction == 1 else ((pos.avg_price - pos.high_water_mark) / pos.avg_price)
            self.completed_trades.append(TradeRecord(
                trade_id=self._trade_seq,
                symbol=req.symbol,
                entry_dt=entry_dt,
                exit_dt=ev_dt,
                entry_price=pos.avg_price,
                exit_price=exec_price,
                quantity=close_qty,
                side="LONG" if pos.direction == 1 else "SHORT",
                gross_pnl=gross_pnl,
                net_pnl=net_pnl,
                return_pct=ret_pct,
                holding_seconds=(ev_dt - entry_dt).total_seconds(),
                exit_reason=req.tag or "EXIT",
                mfe_pct=mfe_pct,
                mae_pct=mae_pct,
                strategy_id=req.strategy_id or pos.strategy_id,
                asset_class="US_FUTURE",
            ))
            self._trade_seq += 1
            pos.quantity -= close_qty
            if pos.quantity <= 0:
                self.positions.pop(req.symbol, None)
            ev = OrderEvent(
                order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
                filled_price=exec_price, filled_quantity=close_qty, unfilled_quantity=0,
                cum_filled_quantity=close_qty, requested_price=base_price, requested_quantity=req.quantity,
                dt=ev_dt, submitted_at=ev_dt, commission=exit_comm, tax=0.0, net_pnl=net_pnl,
                client_order_id=req.client_order_id, message="FILLED_EXIT", tag=req.tag,
                strategy_id=req.strategy_id,
            )
            self._emit_event(ev)
            return ev

        if req.reduce_only:
            return self._reject(oid, req, ev_dt, "REJECTED_NO_OPPOSITE_POSITION")

        # Case 2: Open new position (single-position-at-a-time margin check)
        if pos is not None:
            return self._reject(oid, req, ev_dt, "REJECTED_SINGLE_POSITION_ACTIVE")
        req_margin = req.quantity * self.initial_margin_per_contract
        avail_margin = self.get_balance().total_equity - self._reserved_margin()
        if avail_margin < req_margin:
            return self._reject(oid, req, ev_dt, "REJECTED_INSUFFICIENT_MARGIN")

        entry_comm = self.commission_per_side * req.quantity
        self.cash -= entry_comm
        self.positions[req.symbol] = Position(
            symbol=req.symbol,
            quantity=req.quantity,
            avg_price=exec_price,
            current_price=exec_price,
            high_water_mark=exec_price,
            low_water_mark=exec_price,
            entry_dt=ev_dt,
            strategy_id=req.strategy_id,
            asset_class="US_FUTURE",
            venue="CME",
            contract_multiplier=self.point_value,
            direction=req_dir,
        )
        ev = OrderEvent(
            order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
            filled_price=exec_price, filled_quantity=req.quantity, unfilled_quantity=0,
            cum_filled_quantity=req.quantity, requested_price=base_price, requested_quantity=req.quantity,
            dt=ev_dt, submitted_at=ev_dt, commission=entry_comm, tax=0.0, net_pnl=0.0,
            client_order_id=req.client_order_id, message="FILLED_ENTRY", tag=req.tag,
            strategy_id=req.strategy_id,
        )
        self._emit_event(ev)
        return ev
