"""
Deterministic Backtest Broker Adapter for Korea Market v4.
Implements `IBrokerPort` with `IMarketRules` tick/fee dispatch, slippage,
15:30 closing-auction delayed fill simulation, and `OrderEvent.net_pnl` parity.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time

from adapters._broker_common import (
    apply_buy_position,
    build_sell_trade_record,
    emit_order_event,
    make_reject_event,
    update_position_mtm,
)
from engine.interfaces import ExecutionCallback, IBrokerPort
from engine.market_rules import (
    DEFAULT_COMMISSION_RATE,
    DEFAULT_SELL_TAX_RATE,
    IMarketRules,
    KrxEquityMarketRules,
)
from engine.models import (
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

logger = logging.getLogger("korea_market.adapters.backtest.broker")


class BacktestBrokerAdapter(IBrokerPort):
    """Deterministic backtest execution broker matching v3/v4 KRX microstructure."""

    def __init__(
        self,
        initial_capital: float = 10_000_000.0,
        commission_rate: float = DEFAULT_COMMISSION_RATE,
        tax_rate: float = DEFAULT_SELL_TAX_RATE,
        slippage_rate: float = 0.00035,
        auction_slippage_rate: float = 0.0,
        execution_mode: ExecutionMode = "pessimistic",
        market_rules: IMarketRules | None = None,
        touch_limit_fills: bool = False,
    ) -> None:
        # Tick-driven backtests only: non-marketable LIMIT orders rest and fill on touch.
        self.touch_limit_fills = bool(touch_limit_fills)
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

        self.positions: dict[str, Position] = {}
        self.pending_orders: dict[str, OrderEvent] = {}
        self._pending_reqs: dict[str, tuple[OrderRequest, float]] = {}
        self._reserved_cash: float = 0.0
        self.latest_prices: dict[str, float] = {}
        self._latest_price_dts: dict[str, datetime] = {}
        self._latest_trade_ticks: dict[str, TickEvent] = {}
        self._latest_regular_trade_ticks: dict[str, TickEvent] = {}
        self._latest_regular_bar_date: dict[str, date] = {}
        self.current_dt: datetime | None = None
        self.completed_trades: list[TradeRecord] = []
        self._trade_id_counter: int = 1
        self._order_seq: int = 1
        self._callbacks: list[ExecutionCallback] = []

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        self.execution_mode = mode

    def get_positions(self) -> dict[str, Position]:
        return dict(self.positions)

    def get_position(self, symbol: str) -> Position | None:
        return self.positions.get(symbol)

    def get_pending_orders(self) -> list[OrderEvent]:
        return list(self.pending_orders.values())

    def get_completed_trades(self) -> list[TradeRecord]:
        return list(self.completed_trades)

    async def sync_open_orders(self) -> list[OrderEvent]:
        return []

    def get_balance(self) -> AccountBalance:
        equity = self.cash + sum(
            p.current_price * p.quantity * p.contract_multiplier for p in self.positions.values()
        )
        return AccountBalance(
            total_equity=equity,
            cash=self.cash,
            positions=dict(self.positions),
            initial_capital=self.initial_capital,
        )

    def _emit_event(self, event: OrderEvent) -> None:
        emit_order_event(self._callbacks, event, logger)

    def _reject(self, order_id: str, req: OrderRequest, dt: datetime, reason: str) -> OrderEvent:
        ev = make_reject_event(req, dt, reason, order_id=order_id)
        self._emit_event(ev)
        return ev

    def on_tick(self, tick: TickEvent) -> None:
        is_reg_trade = (
            tick.volume > 0
            and tick.price > 0.0
            and (tick.day_open > 0.0 or tick.krx_day_open > 0.0)
        )
        if tick.volume > 0 and tick.price > 0.0:
            self._latest_trade_ticks[tick.symbol] = tick
        if is_reg_trade:
            self._latest_regular_trade_ticks[tick.symbol] = tick
        self.latest_prices[tick.symbol] = tick.price
        self._latest_price_dts[tick.symbol] = tick.dt
        self.current_dt = tick.dt
        update_position_mtm(self.positions, tick.symbol, tick.price)
        if is_reg_trade and self._pending_reqs:
            self._try_fill_pending_open_auction_tick(tick)
        if self.touch_limit_fills and self._pending_reqs:
            self._fill_touched_limits(tick)

    def _rest_touch_order(
        self, oid: str, req: OrderRequest, ev_dt: datetime, res_cost: float
    ) -> OrderEvent:
        ev = OrderEvent(
            order_id=oid,
            symbol=req.symbol,
            side=req.side,
            status=OrderStatus.PENDING,
            unfilled_quantity=req.quantity,
            requested_price=float(req.price or 0.0),
            requested_quantity=req.quantity,
            dt=ev_dt,
            submitted_at=ev_dt,
            client_order_id=req.client_order_id,
            message="PENDING_LIMIT_TOUCH",
            tag=req.tag,
            strategy_id=req.strategy_id,
        )
        self.pending_orders[oid] = ev
        self._pending_reqs[oid] = (req, res_cost)
        self._reserved_cash += res_cost
        self._emit_event(ev)
        return ev

    def _fill_touched_limits(self, tick: TickEvent) -> None:
        """Touch = fill: resting BUY fills when tick <= limit, SELL when tick >= limit."""
        for oid, (req, res_cost) in list(self._pending_reqs.items()):
            if req.symbol != tick.symbol or req.is_auction or not req.price:
                continue
            limit_px = float(req.price)
            hit = tick.price <= limit_px if req.side == OrderSide.BUY else tick.price >= limit_px
            if not hit:
                continue
            self._pending_reqs.pop(oid, None)
            pend = self.pending_orders.pop(oid, None)
            self._reserved_cash = (
                0.0 if not self._pending_reqs else max(0.0, self._reserved_cash - res_cost)
            )
            sub_at = pend.submitted_at if pend and pend.submitted_at else tick.dt
            if req.side == OrderSide.BUY:
                self._fill_buy(oid, req, limit_px, tick.dt, sub_at, "FILLED_LIMIT_TOUCH")
                continue
            pos = self.positions.get(req.symbol)
            if pos is None or pos.quantity <= 0:
                self._reject(oid, req, tick.dt, "REJECTED_NO_POSITION")
                continue
            self._execute_sell(oid, req, pos, limit_px, tick.dt, sub_at, "FILLED_LIMIT_TOUCH")

    def on_bar(self, bar: MinuteBar) -> None:
        self.latest_prices[bar.symbol] = bar.close
        self._latest_price_dts[bar.symbol] = bar.dt
        self.current_dt = bar.dt
        update_position_mtm(self.positions, bar.symbol, bar.close, high=bar.high, low=bar.low)
        if not bar.is_premarket and bar.volume > 0 and bar.open > 0.0:
            self._latest_regular_bar_date[bar.symbol] = bar.dt.date()
            if self._pending_reqs:
                self._try_fill_pending_open_auction_bar(bar)
        if self._pending_reqs and bar.time >= time(15, 30) and bar.volume > 0 and bar.close > 0.0:
            self._try_fill_pending_auction_orders(bar)

    def _fill_buy(
        self,
        oid: str,
        req: OrderRequest,
        exec_price: float,
        ev_dt: datetime,
        submitted_at: datetime,
        message: str,
    ) -> OrderEvent:
        trade_amount = self.market_rules.notional_value(exec_price, req.quantity)
        commission, _ = self.market_rules.compute_fees(
            OrderSide.BUY, exec_price, req.quantity, venue=req.exchange or ""
        )
        total_cost = trade_amount + commission
        if (self.cash - self._reserved_cash) < total_cost:
            return self._reject(oid, req, ev_dt, "REJECTED_INSUFFICIENT_FUNDS")
        self.cash -= total_cost
        apply_buy_position(
            self.positions,
            req.symbol,
            req.quantity,
            exec_price,
            ev_dt,
            strategy_id=req.strategy_id,
            asset_class=req.asset_class,
            venue=req.exchange or "KRX",
            contract_multiplier=self.market_rules.contract_multiplier,
        )
        ev = OrderEvent(
            order_id=oid,
            symbol=req.symbol,
            side=req.side,
            status=OrderStatus.FILLED,
            filled_price=exec_price,
            filled_quantity=req.quantity,
            unfilled_quantity=0,
            cum_filled_quantity=req.quantity,
            requested_price=float(req.price or 0.0),
            requested_quantity=req.quantity,
            dt=ev_dt,
            submitted_at=submitted_at,
            commission=commission,
            tax=0.0,
            net_pnl=0.0,
            client_order_id=req.client_order_id,
            message=message,
            tag=req.tag,
            strategy_id=req.strategy_id,
        )
        self._emit_event(ev)
        return ev

    def _fill_pending_open_auction_sell(
        self, symbol: str, open_px: float, ev_dt: datetime
    ) -> None:
        matched_ids = [
            oid
            for oid, (req, _) in self._pending_reqs.items()
            if req.symbol == symbol and req.is_auction and req.side == OrderSide.SELL
        ]
        for oid in matched_ids:
            req, res_cost = self._pending_reqs.pop(oid)
            pend_ev = self.pending_orders.pop(oid, None)
            self._reserved_cash = (
                0.0 if not self._pending_reqs else max(0.0, self._reserved_cash - res_cost)
            )
            submitted_at = pend_ev.submitted_at if pend_ev and pend_ev.submitted_at else ev_dt
            pos = self.positions.get(req.symbol)
            if pos is None or pos.quantity <= 0:
                self._reject(oid, req, ev_dt, "REJECTED_NO_POSITION")
                continue
            exec_price = self.market_rules.round_price(
                open_px * (1.0 - self.auction_slippage_rate), side="SELL", round_mode="floor"
            )
            self._execute_sell(oid, req, pos, exec_price, ev_dt, submitted_at, "FILLED_OPEN_AUCTION")

    def _fill_pending_open_auction_buy(
        self, symbol: str, open_px: float, ev_dt: datetime
    ) -> None:
        if ev_dt.time() >= time(12, 0):
            return
        matched_ids = [
            oid
            for oid, (req, _) in self._pending_reqs.items()
            if req.symbol == symbol
            and req.is_auction
            and req.side == OrderSide.BUY
            and (
                (pend := self.pending_orders.get(oid)) is not None
                and pend.message == "PENDING_OPEN_AUCTION"
            )
        ]
        for oid in matched_ids:
            req, res_cost = self._pending_reqs.pop(oid)
            pend_ev = self.pending_orders.pop(oid, None)
            self._reserved_cash = (
                0.0 if not self._pending_reqs else max(0.0, self._reserved_cash - res_cost)
            )
            collar_cap = float(req.price or 0.0)
            submitted_at = pend_ev.submitted_at if pend_ev and pend_ev.submitted_at else ev_dt
            if collar_cap > 0.0 and open_px > collar_cap:
                self._emit_event(
                    OrderEvent(
                        order_id=oid,
                        symbol=req.symbol,
                        side=req.side,
                        status=OrderStatus.CANCELLED,
                        requested_price=collar_cap,
                        requested_quantity=req.quantity,
                        dt=ev_dt,
                        submitted_at=submitted_at,
                        client_order_id=req.client_order_id,
                        message="COLLAR_CAP_EXCEEDED",
                        tag=req.tag,
                        strategy_id=req.strategy_id,
                    )
                )
                continue
            exec_price = self.market_rules.round_price(
                open_px * (1.0 + self.auction_slippage_rate), side="BUY", round_mode="ceil"
            )
            self._fill_buy(oid, req, exec_price, ev_dt, submitted_at, "FILLED_OPEN_AUCTION")

    def _try_fill_pending_open_auction_tick(self, tick: TickEvent) -> None:
        open_px = (
            tick.krx_day_open
            if tick.krx_day_open > 0.0
            else (tick.day_open if tick.day_open > 0.0 else tick.price)
        )
        self._fill_pending_open_auction_buy(tick.symbol, open_px, tick.dt)
        self._fill_pending_open_auction_sell(tick.symbol, open_px, tick.dt)

    def _try_fill_pending_open_auction_bar(self, bar: MinuteBar) -> None:
        self._fill_pending_open_auction_buy(bar.symbol, bar.open, bar.dt)
        self._fill_pending_open_auction_sell(bar.symbol, bar.open, bar.dt)

    def _try_fill_pending_auction_orders(self, bar: MinuteBar) -> None:
        matched_ids = [
            oid
            for oid, (req, _) in self._pending_reqs.items()
            if req.symbol == bar.symbol
            and req.is_auction
            and req.side == OrderSide.BUY
            and (
                (pend := self.pending_orders.get(oid)) is None
                or pend.message != "PENDING_OPEN_AUCTION"
            )
        ]
        for oid in matched_ids:
            req, res_cost = self._pending_reqs.pop(oid)
            pend_ev = self.pending_orders.pop(oid, None)
            self._reserved_cash = (
                0.0 if not self._pending_reqs else max(0.0, self._reserved_cash - res_cost)
            )
            collar_cap = float(req.price or 0.0)
            submitted_at = pend_ev.submitted_at if pend_ev else bar.dt
            if collar_cap > 0.0 and bar.close > collar_cap:
                self._emit_event(
                    OrderEvent(
                        order_id=oid,
                        symbol=req.symbol,
                        side=req.side,
                        status=OrderStatus.CANCELLED,
                        requested_price=collar_cap,
                        requested_quantity=req.quantity,
                        dt=bar.dt,
                        submitted_at=submitted_at,
                        client_order_id=req.client_order_id,
                        message="COLLAR_CAP_EXCEEDED",
                        tag=req.tag,
                        strategy_id=req.strategy_id,
                    )
                )
                continue
            exec_price = self.market_rules.round_price(
                bar.close * (1.0 + self.auction_slippage_rate), side="BUY", round_mode="ceil"
            )
            self._fill_buy(oid, req, exec_price, bar.dt, submitted_at, "FILLED_CLOSE_AUCTION")

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        ev_dt = req.created_at or self.current_dt
        if ev_dt is None:
            raise ValueError(
                "BacktestBrokerAdapter.submit_order requires a deterministic timestamp: "
                "set req.created_at or drive current_dt via on_tick/on_bar first "
                "(wall-clock time must never leak into backtest replay)"
                f" (symbol={req.symbol!r}, side={req.side!r})"
            )
        oid = req.client_order_id or f"ord_{self._order_seq}"
        self._order_seq += 1

        if req.is_auction and req.side == OrderSide.BUY:
            limit_px = float(req.price or 0.0)
            if limit_px <= 0.0 or req.quantity <= 0:
                return self._reject(oid, req, ev_dt, "REJECTED_ZERO_PRICE")
            comm, _ = self.market_rules.compute_fees(
                OrderSide.BUY, limit_px, req.quantity, venue=req.exchange or ""
            )
            res_cost = self.market_rules.notional_value(limit_px, req.quantity) + comm
            if (self.cash - self._reserved_cash) < res_cost:
                return self._reject(oid, req, ev_dt, "REJECTED_INSUFFICIENT_FUNDS")
            self._reserved_cash += res_cost
            auction_msg = (
                "PENDING_OPEN_AUCTION" if ev_dt.time() < time(12, 0) else "PENDING_CLOSE_AUCTION"
            )
            ev = OrderEvent(
                order_id=oid,
                symbol=req.symbol,
                side=req.side,
                status=OrderStatus.PENDING,
                unfilled_quantity=req.quantity,
                requested_price=limit_px,
                requested_quantity=req.quantity,
                dt=ev_dt,
                submitted_at=ev_dt,
                client_order_id=req.client_order_id,
                message=auction_msg,
                tag=req.tag,
                strategy_id=req.strategy_id,
            )
            self.pending_orders[oid] = ev
            self._pending_reqs[oid] = (req, res_cost)
            self._emit_event(ev)
            return ev

        if req.is_auction and req.side == OrderSide.SELL:
            if req.quantity <= 0:
                return self._reject(oid, req, ev_dt, "REJECTED_ZERO_PRICE")
            pos = self.positions.get(req.symbol)
            if pos is None or pos.quantity <= 0:
                return self._reject(oid, req, ev_dt, "REJECTED_NO_POSITION")
            reg_tick = self._latest_regular_trade_ticks.get(req.symbol)
            tick_ready = (
                reg_tick is not None
                and reg_tick.dt.date() == ev_dt.date()
                and reg_tick.dt <= ev_dt
            )
            bar_ready = self._latest_regular_bar_date.get(req.symbol) == ev_dt.date()
            if not (tick_ready or bar_ready):
                ev = OrderEvent(
                    order_id=oid,
                    symbol=req.symbol,
                    side=req.side,
                    status=OrderStatus.PENDING,
                    unfilled_quantity=req.quantity,
                    requested_price=float(req.price or 0.0),
                    requested_quantity=req.quantity,
                    dt=ev_dt,
                    submitted_at=ev_dt,
                    client_order_id=req.client_order_id,
                    message="PENDING_OPEN_AUCTION",
                    tag=req.tag,
                    strategy_id=req.strategy_id,
                )
                self.pending_orders[oid] = ev
                self._pending_reqs[oid] = (req, 0.0)
                self._emit_event(ev)
                return ev

        base_price = (
            float(req.price)
            if (req.price is not None and req.price > 0.0)
            else self.latest_prices.get(req.symbol, 0.0)
        )
        if (
            self.touch_limit_fills
            and req.side == OrderSide.SELL
            and req.tag
            in (
                "KRX_OPEN_AUCTION_RESERVE_EXIT",
                "KRX_OPEN_UNCONFIRMED_EXIT",
            )
        ):
            # A scheduled sell can precede the first tick for this symbol.
            # The position mark and even a recorded opening quote cannot prove a fill.
            tick = self._latest_regular_trade_ticks.get(req.symbol)
            if tick is None or tick.dt.date() != ev_dt.date() or tick.dt > ev_dt:
                return self._reject(oid, req, ev_dt, "REJECTED_NO_SAME_DAY_TRADE")
            base_price = tick.price
        if base_price <= 0.0 or req.quantity <= 0:
            return self._reject(oid, req, ev_dt, "REJECTED_ZERO_PRICE")

        touch_px = (
            float(req.price)
            if (
                self.touch_limit_fills
                and req.order_type == OrderType.LIMIT
                and not req.is_auction
                and req.price is not None
                and req.price > 0.0
            )
            else 0.0
        )
        last_px_dt = self._latest_price_dts.get(req.symbol)
        has_fresh_px = (
            last_px_dt is not None
            and last_px_dt.date() == ev_dt.date()
            and last_px_dt <= ev_dt
        )
        last_px = self.latest_prices.get(req.symbol, 0.0) if has_fresh_px else 0.0

        if req.side == OrderSide.BUY:
            if touch_px > 0.0:
                if last_px <= 0.0 or last_px > touch_px:
                    comm, _ = self.market_rules.compute_fees(
                        OrderSide.BUY, touch_px, req.quantity, venue=req.exchange or ""
                    )
                    res_cost = self.market_rules.notional_value(touch_px, req.quantity) + comm
                    if (self.cash - self._reserved_cash) < res_cost:
                        return self._reject(oid, req, ev_dt, "REJECTED_INSUFFICIENT_FUNDS")
                    return self._rest_touch_order(oid, req, ev_dt, res_cost)
                # Marketable LIMIT BUY: never fills above the limit price (`touch_px`).
                slipped = self.market_rules.round_price(
                    last_px * (1.0 + self.slippage_rate), side="BUY", round_mode="ceil"
                )
                exec_price = min(touch_px, slipped)
                return self._fill_buy(oid, req, exec_price, ev_dt, ev_dt, "FILLED")
            exec_price = self.market_rules.round_price(
                base_price * (1.0 + self.slippage_rate), side="BUY", round_mode="ceil"
            )
            return self._fill_buy(oid, req, exec_price, ev_dt, ev_dt, "FILLED")

        pos = self.positions.get(req.symbol)
        if pos is None or pos.quantity <= 0:
            return self._reject(oid, req, ev_dt, "REJECTED_NO_POSITION")
        if touch_px > 0.0:
            if last_px <= 0.0 or last_px < touch_px:
                return self._rest_touch_order(oid, req, ev_dt, 0.0)
            # Marketable limit sell: fills at the limit itself (no slippage on a limit).
            return self._execute_sell(oid, req, pos, touch_px, ev_dt, ev_dt, "FILLED")
        zero_slip = req.is_auction or (req.exchange == "NXT" and req.order_type == OrderType.LIMIT)
        eff_slip = self.auction_slippage_rate if zero_slip else self.slippage_rate
        exec_price = self.market_rules.round_price(
            base_price * (1.0 - eff_slip), side="SELL", round_mode="floor"
        )
        return self._execute_sell(oid, req, pos, exec_price, ev_dt, ev_dt, "FILLED")

    def _execute_sell(
        self,
        oid: str,
        req: OrderRequest,
        pos: Position,
        exec_price: float,
        ev_dt: datetime,
        submitted_at: datetime,
        message: str,
    ) -> OrderEvent:
        fill_qty = min(req.quantity, pos.quantity)
        sell_comm, sell_tax = self.market_rules.compute_fees(
            OrderSide.SELL, exec_price, fill_qty, venue=req.exchange or ""
        )
        buy_comm, _ = self.market_rules.compute_fees(
            OrderSide.BUY, pos.avg_price, fill_qty, venue=pos.venue or ""
        )
        record, commission, tax, net_pnl = build_sell_trade_record(
            self._trade_id_counter,
            pos,
            exec_price,
            fill_qty,
            ev_dt,
            self.commission_rate,
            self.tax_rate,
            side="BUY",
            exit_reason=req.tag or "SELL",
            strategy_id=req.strategy_id,
            contract_multiplier=pos.contract_multiplier,
            commission_override=sell_comm,
            tax_override=sell_tax,
            buy_commission_override=buy_comm,
        )
        self.cash += self.market_rules.notional_value(exec_price, fill_qty) - commission - tax
        self.completed_trades.append(record)
        self._trade_id_counter += 1
        if fill_qty >= pos.quantity:
            self.positions.pop(req.symbol, None)
        else:
            pos.quantity -= fill_qty
        ev = OrderEvent(
            order_id=oid,
            symbol=req.symbol,
            side=req.side,
            status=OrderStatus.FILLED,
            filled_price=exec_price,
            filled_quantity=fill_qty,
            unfilled_quantity=0,
            cum_filled_quantity=fill_qty,
            requested_price=float(req.price or 0.0),
            requested_quantity=req.quantity,
            dt=ev_dt,
            submitted_at=submitted_at,
            commission=commission,
            tax=tax,
            net_pnl=net_pnl,
            client_order_id=req.client_order_id,
            message=message,
            tag=req.tag,
            strategy_id=req.strategy_id,
        )
        self._emit_event(ev)
        return ev

    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        pend = self.pending_orders.get(order_id)
        if pend is None:
            return False
        cancel_dt = self.current_dt or pend.dt or pend.submitted_at
        if cancel_dt is None:
            raise ValueError(
                "BacktestBrokerAdapter.cancel_order requires a deterministic timestamp: "
                "current_dt, pend.dt, and pend.submitted_at are all None "
                "(wall-clock time must never leak into backtest replay)"
                f" (order_id={order_id!r}, symbol={pend.symbol!r})"
            )
        pend = self.pending_orders.pop(order_id, None)
        req_entry = self._pending_reqs.pop(order_id, None)
        if req_entry is not None:
            self._reserved_cash = (
                0.0 if not self._pending_reqs else max(0.0, self._reserved_cash - req_entry[1])
            )
        if pend is None:
            return False
        self._emit_event(
            OrderEvent(
                order_id=pend.order_id,
                symbol=pend.symbol,
                side=pend.side,
                status=OrderStatus.CANCELLED,
                cum_filled_quantity=pend.cum_filled_quantity,
                dt=cancel_dt,
                submitted_at=pend.submitted_at,
                client_order_id=pend.client_order_id,
                message="CANCELLED",
                tag=pend.tag,
                strategy_id=pend.strategy_id,
            )
        )
        return True

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        ids = [
            oid for oid, ev in self.pending_orders.items() if symbol is None or ev.symbol == symbol
        ]
        for oid in ids:
            await self.cancel_order(oid, symbol or "")
        return ids
