"""Deterministic Bidirectional Sim Spot Broker Adapter (`v4/adapters/sim/spot/broker.py`)."""
from __future__ import annotations

import logging
from datetime import datetime, time

from adapters.common._broker_common import (
    apply_position_fill,
    build_close_trade_record,
    emit_order_event,
    make_reject_event,
    update_position_mtm,
)
from adapters.sim.spot._dates import KST, ensure_kst
from core.accounts import AccountProfile
from core.assets import RoundingMode
from core.models import (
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
from core.ports import BrokerCapabilities, ExecutionCallback, IBrokerPort
from core.registry import BrokerRegistry
from core.rules import IMarketRules, KrxEquityMarketRules

logger = logging.getLogger("korea_market.adapters.sim.spot.broker")


class SimSpotBrokerAdapter(IBrokerPort):
    """Deterministic backtest execution broker matching KRX & global spot microstructure."""

    def __init__(
        self,
        profile: AccountProfile | None = None,
        *,
        initial_capital: float = 10_000_000.0,
        commission_rate: float = 0.00014,
        tax_rate: float = 0.0018,
        slippage_rate: float = 0.00035,
        auction_slippage_rate: float = 0.0,
        execution_mode: ExecutionMode = "pessimistic",
        market_rules: IMarketRules | None = None,
        supports_shorting: bool = False,
        auction_close_time: time = time(15, 30),
    ) -> None:
        self._account_id = profile.account_id if profile is not None else "sim_spot"
        self.initial_capital = float(initial_capital)
        self.cash = float(initial_capital)
        self.commission_rate = float(commission_rate)
        self.tax_rate = float(tax_rate)
        self.slippage_rate = float(slippage_rate)
        self.auction_slippage_rate = float(auction_slippage_rate)
        self.execution_mode: ExecutionMode = execution_mode
        self.market_rules: IMarketRules = market_rules or KrxEquityMarketRules(
            commission_rate=self.commission_rate, tax_rate=self.tax_rate
        )
        self.supports_shorting = bool(supports_shorting)
        self.auction_close_time = auction_close_time

        self.positions: dict[str, Position] = {}
        self.pending_orders: dict[str, OrderEvent] = {}
        self._pending_reqs: dict[str, tuple[OrderRequest, float]] = {}
        self.latest_prices: dict[str, float] = {}
        self.completed_trades: list[TradeRecord] = []
        self._callbacks: list[ExecutionCallback] = []
        self._reserved_cash, self._trade_id_counter, self._order_seq = 0.0, 1, 1
        self.current_dt, self._new_entries_locked = None, None

    @property
    def broker_name(self) -> str: return "sim_spot"
    @property
    def account_id(self) -> str: return self._account_id
    @property
    def is_simulated(self) -> bool: return True
    @property
    def realized_pnl(self) -> float: return sum(t.net_pnl for t in self.completed_trades)

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(supports_limit_tp=True, supports_shorting=self.supports_shorting, supports_extended_hours=True)

    async def start(self) -> None: return None
    async def stop(self) -> None: return None
    async def check_connectivity(self) -> tuple[bool, str]: return True, "sim_spot ready"
    def _lock_new_entries(self, reason: str) -> None: self._new_entries_locked = reason
    def on_execution_event(self, cb: ExecutionCallback) -> None: self._callbacks.append(cb)
    def set_execution_mode(self, mode: ExecutionMode) -> None: self.execution_mode = mode
    def get_positions(self) -> dict[str, Position]: return dict(self.positions)
    def get_position(self, symbol: str) -> Position | None: return self.positions.get(symbol)
    def get_pending_orders(self) -> list[OrderEvent]: return list(self.pending_orders.values())
    def get_completed_trades(self) -> list[TradeRecord]: return list(self.completed_trades)

    def get_balance(self) -> AccountBalance:
        equity = self.cash + sum(p.direction * p.current_price * p.quantity * p.contract_multiplier for p in self.positions.values())
        return AccountBalance(total_equity=equity, cash=self.cash, positions=dict(self.positions), initial_capital=self.initial_capital)

    def _emit_event(self, event: OrderEvent) -> None:
        emit_order_event(self._callbacks, event, logger)

    def _reject(self, order_id: str, req: OrderRequest, dt: datetime, reason: str) -> OrderEvent:
        ev = make_reject_event(req, dt, reason, order_id=order_id); self._emit_event(ev); return ev

    def on_tick(self, tick: TickEvent) -> None:
        self.latest_prices[tick.symbol] = tick.price
        self.current_dt = ensure_kst(tick.dt)
        update_position_mtm(self.positions, tick.symbol, tick.price)

    def on_bar(self, bar: MinuteBar) -> None:
        self.latest_prices[bar.symbol] = bar.close
        self.current_dt = ensure_kst(bar.dt)
        update_position_mtm(self.positions, bar.symbol, bar.close, high=bar.high, low=bar.low)
        if self._pending_reqs and bar.volume > 0 and bar.close > 0.0:  # keep pending auctions
            if bar.time >= self.auction_close_time:
                self._try_fill_pending_auction_orders(bar)
            else:
                from adapters.sim.spot.broker_open_auction import pending_open_auction_exits; pending_open_auction_exits(self, bar)

    def _execute_open_or_close(
        self, oid: str, req: OrderRequest, exec_price: float, ev_dt: datetime, submitted_at: datetime, msg: str
    ) -> OrderEvent:
        pos = self.positions.get(req.symbol)
        is_closing_short = req.side == OrderSide.BUY and pos is not None and pos.direction < 0
        is_closing_long = req.side == OrderSide.SELL and pos is not None and pos.direction > 0

        if is_closing_long or is_closing_short:
            assert pos is not None
            fill_qty = min(req.quantity, pos.quantity)
            exit_comm, exit_tax = self.market_rules.compute_fees(req.side, exec_price, fill_qty, venue=req.exchange or "")
            entry_side = OrderSide.BUY if pos.direction > 0 else OrderSide.SELL
            entry_comm, _ = self.market_rules.compute_fees(entry_side, pos.avg_price, fill_qty, venue=pos.venue or "")
            record, commission, tax, net_pnl = build_close_trade_record(
                self._trade_id_counter, pos, exec_price, fill_qty, ev_dt,
                self.commission_rate, self.tax_rate,
                side="BUY" if pos.direction > 0 else "SHORT",
                exit_reason=req.tag or req.side.value, strategy_id=req.strategy_id or pos.strategy_id,
                contract_multiplier=pos.contract_multiplier,
                commission_override=exit_comm, tax_override=exit_tax, entry_commission_override=entry_comm,
            )
            proceeds = self.market_rules.notional_value(exec_price, fill_qty)
            if pos.direction > 0:
                self.cash += proceeds - commission - tax
            else:
                self.cash -= proceeds + commission + tax
            self.completed_trades.append(record)
            self._trade_id_counter += 1
            if fill_qty >= pos.quantity:
                self.positions.pop(req.symbol, None)
            else:
                pos.quantity -= fill_qty
            ev = OrderEvent(
                order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
                filled_price=exec_price, filled_quantity=fill_qty, unfilled_quantity=0,
                cum_filled_quantity=fill_qty, requested_price=float(req.price or 0.0),
                requested_quantity=req.quantity, dt=ev_dt, submitted_at=submitted_at,
                commission=commission, tax=tax, net_pnl=net_pnl,
                client_order_id=req.client_order_id, message=msg, tag=req.tag,
                strategy_id=req.strategy_id, is_entry=False, reduce_only=True,
            )
            self._emit_event(ev)
            return ev

        if req.side == OrderSide.SELL and not self.supports_shorting:
            return self._reject(oid, req, ev_dt, "REJECTED_NO_POSITION")
        if self._new_entries_locked:
            return self._reject(oid, req, ev_dt, f"REJECTED_ENTRY_LOCKED:{self._new_entries_locked}")

        direction = 1 if req.side == OrderSide.BUY else -1
        trade_amount = self.market_rules.notional_value(exec_price, req.quantity)
        commission, tax = self.market_rules.compute_fees(req.side, exec_price, req.quantity, venue=req.exchange or "")
        if direction > 0:
            total_cost = trade_amount + commission
            if (self.cash - self._reserved_cash) < total_cost:
                return self._reject(oid, req, ev_dt, "REJECTED_INSUFFICIENT_FUNDS")
            self.cash -= total_cost
        else:
            if (self.cash - self._reserved_cash) < (trade_amount + commission + tax):
                return self._reject(oid, req, ev_dt, "REJECTED_INSUFFICIENT_FUNDS")
            self.cash += trade_amount - commission - tax

        apply_position_fill(
            self.positions, req.symbol, req.quantity, exec_price, ev_dt, direction=direction,
            strategy_id=req.strategy_id, asset_class=req.asset_class, venue=req.exchange or "KRX",
            contract_multiplier=self.market_rules.contract_multiplier,
        )
        ev = OrderEvent(
            order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.FILLED,
            filled_price=exec_price, filled_quantity=req.quantity, unfilled_quantity=0,
            cum_filled_quantity=req.quantity, requested_price=float(req.price or 0.0),
            requested_quantity=req.quantity, dt=ev_dt, submitted_at=submitted_at,
            commission=commission, tax=tax, net_pnl=0.0,
            client_order_id=req.client_order_id, message=msg, tag=req.tag,
            strategy_id=req.strategy_id, is_entry=True, reduce_only=False,
        )
        self._emit_event(ev)
        return ev

    def _try_fill_pending_auction_orders(self, bar: MinuteBar) -> None:
        matched_ids = [
            oid for oid, (req, _) in self._pending_reqs.items()
            if req.symbol == bar.symbol and req.is_auction
        ]
        for oid in matched_ids:
            req, res_cost = self._pending_reqs.pop(oid)
            pend_ev = self.pending_orders.pop(oid, None)
            self._reserved_cash = 0.0 if not self._pending_reqs else max(0.0, self._reserved_cash - res_cost)
            collar_cap = float(req.price or 0.0)
            submitted_at = pend_ev.submitted_at if pend_ev else ensure_kst(bar.dt)
            bar_dt = ensure_kst(bar.dt)
            cap_exceeded = (req.side == OrderSide.BUY and collar_cap > 0.0 and bar.close > collar_cap) or (
                req.side == OrderSide.SELL and collar_cap > 0.0 and bar.close < collar_cap
            )
            if cap_exceeded:
                self._emit_event(OrderEvent(
                    order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.CANCELLED,
                    requested_price=collar_cap, requested_quantity=req.quantity, dt=bar_dt,
                    submitted_at=submitted_at, client_order_id=req.client_order_id,
                    message="COLLAR_CAP_EXCEEDED", tag=req.tag, strategy_id=req.strategy_id,
                    is_entry=req.is_entry, reduce_only=req.reduce_only,
                ))
                continue
            slip = self.auction_slippage_rate
            raw_px = bar.close * (1.0 + slip) if req.side == OrderSide.BUY else bar.close * (1.0 - slip)
            exec_price = self.market_rules.round_price(raw_px, side=req.side.value, mode=RoundingMode.ADVERSE)
            self._execute_open_or_close(oid, req, exec_price, bar_dt, submitted_at, "FILLED_CLOSE_AUCTION")

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        oid = req.client_order_id or f"ord_{self._order_seq}"
        self._order_seq += 1
        ev_dt = ensure_kst(req.created_at or self.current_dt or datetime.now(KST))

        if req.is_auction and req.is_entry and not req.reduce_only:
            if req.side == OrderSide.SELL and not self.supports_shorting:
                return self._reject(oid, req, ev_dt, "REJECTED_NO_POSITION")
            if self._new_entries_locked:
                return self._reject(oid, req, ev_dt, f"REJECTED_ENTRY_LOCKED:{self._new_entries_locked}")
            limit_px = float(req.price or 0.0)
            if limit_px <= 0.0 or req.quantity <= 0:
                return self._reject(oid, req, ev_dt, "REJECTED_ZERO_PRICE")
            comm, _ = self.market_rules.compute_fees(req.side, limit_px, req.quantity, venue=req.exchange or "")
            res_cost = self.market_rules.notional_value(limit_px, req.quantity) + comm
            if (self.cash - self._reserved_cash) < res_cost:
                return self._reject(oid, req, ev_dt, "REJECTED_INSUFFICIENT_FUNDS")
            self._reserved_cash += res_cost
            ev = OrderEvent(
                order_id=oid, symbol=req.symbol, side=req.side, status=OrderStatus.PENDING,
                unfilled_quantity=req.quantity, requested_price=limit_px, requested_quantity=req.quantity,
                dt=ev_dt, submitted_at=ev_dt, client_order_id=req.client_order_id,
                message="PENDING_CLOSE_AUCTION", tag=req.tag, strategy_id=req.strategy_id,
                is_entry=req.is_entry, reduce_only=req.reduce_only,
            )
            self.pending_orders[oid] = ev
            self._pending_reqs[oid] = (req, res_cost)
            self._emit_event(ev)
            return ev

        if req.is_auction and not req.is_entry and req.reduce_only and (req.price is None or req.price <= 0.0):
            from adapters.sim.spot.broker_open_auction import queue_open_auction_exit; return queue_open_auction_exit(self, oid, req, ev_dt)
        base_price = float(req.price) if (req.price is not None and req.price > 0.0) else self.latest_prices.get(req.symbol, 0.0)
        if base_price <= 0.0 or req.quantity <= 0:
            return self._reject(oid, req, ev_dt, "REJECTED_ZERO_PRICE")

        zero_slip = req.exchange == "NXT" and req.order_type == OrderType.LIMIT
        eff_slip = self.auction_slippage_rate if zero_slip else self.slippage_rate
        raw_px = base_price * (1.0 + eff_slip) if req.side == OrderSide.BUY else base_price * (1.0 - eff_slip)
        exec_price = self.market_rules.round_price(raw_px, side=req.side.value, mode=RoundingMode.ADVERSE)
        return self._execute_open_or_close(oid, req, exec_price, ev_dt, ev_dt, "FILLED")

    async def cancel_order(self, order_id: str, symbol: str = "", qty: int | None = None) -> bool:
        pend = self.pending_orders.pop(order_id, None)
        req_entry = self._pending_reqs.pop(order_id, None)
        if req_entry is not None:
            self._reserved_cash = 0.0 if not self._pending_reqs else max(0.0, self._reserved_cash - req_entry[1])
        if pend is None:
            return False
        self._emit_event(OrderEvent(
            order_id=pend.order_id, symbol=pend.symbol, side=pend.side, status=OrderStatus.CANCELLED,
            cum_filled_quantity=pend.cum_filled_quantity, dt=self.current_dt or datetime.now(KST),
            submitted_at=pend.submitted_at, client_order_id=pend.client_order_id,
            message="CANCELLED", tag=pend.tag, strategy_id=pend.strategy_id,
            is_entry=pend.is_entry, reduce_only=pend.reduce_only,
        ))
        return True

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        ids = [oid for oid, ev in self.pending_orders.items() if symbol is None or ev.symbol == symbol]
        for oid in ids:
            await self.cancel_order(oid, symbol or "")
        return ids


BacktestBrokerAdapter = SimSpotBrokerAdapter
BrokerRegistry.register("sim_spot", SimSpotBrokerAdapter)
