"""In-memory fake ports implementing v4/interfaces.py for deterministic unit/integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from datetime import date, datetime, time
from typing import Any

from core.krx_ticks import round_to_krx_tick
from v4.interfaces import (
    ExecutionCallback,
    IBrokerPort,
    IClock,
    IConditionSearchPort,
    IEntryComponent,
    IExitComponent,
    IMarketDataPort,
    IRealtimeFeedPort,
    IScannerComponent,
)
from v4.market_rules import DEFAULT_COMMISSION_RATE, DEFAULT_SELL_TAX_RATE
from v4.models import (
    AccountBalance,
    ConditionCandidate,
    EntrySignal,
    ExecutionMode,
    ExitSignal,
    IntradaySnapshot,
    MarketEvent,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    Position,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
    TradeRecord,
)
from v4.strategy.composite import CompositeStrategyV4


class FakeClock(IClock):
    def __init__(self, initial_dt: datetime | None = None) -> None:
        self._now = initial_dt or datetime(2026, 11, 26, 9, 0)

    def now(self) -> datetime:
        return self._now

    def sync_time(self, dt: datetime) -> None:
        self._now = dt

    async def sleep(self, seconds: float) -> None:
        return None


class AdvancingClock(FakeClock):
    """FakeClock whose `sleep` advances virtual time (no real waiting)."""

    def __init__(self, initial_dt: datetime | None = None) -> None:
        super().__init__(initial_dt or datetime(2026, 11, 26, 9, 0))
        self.slept_total: float = 0.0
        self.sleep_calls: list[float] = []

    async def sleep(self, seconds: float) -> None:
        from datetime import timedelta

        self._now = self._now + timedelta(seconds=float(seconds))
        self.slept_total += float(seconds)
        self.sleep_calls.append(float(seconds))


class FakeMarketData(IMarketDataPort):
    def __init__(
        self,
        schedules: dict[date, SessionSchedule] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        prev_closes: dict[str, float] | None = None,
    ) -> None:
        self.schedules = schedules or {}
        self.features = features or {}
        self.prev_closes = prev_closes or {}

    async def get_session_schedule(self, d: date) -> SessionSchedule:
        return self.schedules.get(d, SessionSchedule(trade_date=d))

    async def get_symbol_features(self, d: date) -> dict[str, SymbolFeatures]:
        return dict(self.features)

    async def get_prev_closes(self, d: date) -> dict[str, float]:
        return dict(self.prev_closes)


class FakeConditionSearch(IConditionSearchPort):
    def __init__(self) -> None:
        self.polls: dict[datetime, list[ConditionCandidate]] = {}
        self.snapshots: dict[str, IntradaySnapshot] = {}
        self.recent_bars: dict[str, list[MinuteBar]] = {}
        self.poll_calls: list[tuple[datetime, str]] = []
        self.snapshot_calls: list[str] = []
        self.recent_bar_calls: list[str] = []

    async def poll_candidates(self, as_of: datetime, seq: str = "0") -> list[ConditionCandidate]:
        self.poll_calls.append((as_of, seq))
        return list(self.polls.get(as_of, []))

    async def get_intraday_snapshot(self, symbol: str, as_of: datetime) -> IntradaySnapshot | None:
        self.snapshot_calls.append(symbol)
        return self.snapshots.get(symbol)

    async def get_recent_minute_bars(
        self, symbol: str, as_of: datetime, limit: int = 30
    ) -> list[MinuteBar]:
        self.recent_bar_calls.append(symbol)
        return list(self.recent_bars.get(symbol, []))[-limit:]


class FakeFeed(IRealtimeFeedPort):
    def __init__(self, events: list[MarketEvent], max_subscriptions: int | None = None) -> None:
        self.events = events
        self.max_subscriptions = max_subscriptions
        self.subscriptions: dict[str, bool | None] = {}
        self.unsubscribed: list[str] = []
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def subscribe(self, symbol: str, is_nxt: bool | None = None) -> bool:
        if (
            symbol not in self.subscriptions
            and self.max_subscriptions is not None
            and len(self.subscriptions) >= self.max_subscriptions
        ):
            return False
        self.subscriptions[symbol] = is_nxt
        return True

    async def unsubscribe(self, symbol: str) -> None:
        self.subscriptions.pop(symbol, None)
        self.unsubscribed.append(symbol)

    def active_symbols(self) -> list[str]:
        return list(self.subscriptions.keys())

    async def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        for ev in self.events:
            yield ev


class FakeBroker(IBrokerPort):
    def __init__(
        self,
        initial_capital: float = 10_000_000.0,
        slippage_rate: float = 0.00035,
        comm_rate: float = DEFAULT_COMMISSION_RATE,
        tax_rate: float = DEFAULT_SELL_TAX_RATE,
    ) -> None:
        self.initial_capital = initial_capital
        self.cash = initial_capital
        self.slippage_rate = slippage_rate
        self.comm_rate = comm_rate
        self.tax_rate = tax_rate
        self.execution_mode: ExecutionMode = "pessimistic"
        self.positions: dict[str, Position] = {}
        self.pending: dict[str, OrderEvent] = {}
        self.latest_prices: dict[str, float] = {}
        self.completed_trades: list[TradeRecord] = []
        self.submitted_requests: list[OrderRequest] = []
        self.buy_outcomes: dict[str, OrderStatus] = {}
        self._callbacks: list[ExecutionCallback] = []
        self._current_dt: datetime | None = None
        self._seq = 1
        self.emit_on_submit: bool = True
        self.on_submit_hook: Callable[[OrderRequest], None] | None = None
        self.on_cancel_hook: Callable[[str | None], None] | None = None

    def get_balance(self) -> AccountBalance:
        eq = self.cash + sum(p.current_price * p.quantity for p in self.positions.values())
        return AccountBalance(
            total_equity=eq,
            cash=self.cash,
            positions=dict(self.positions),
            initial_capital=self.initial_capital,
        )

    def get_positions(self) -> dict[str, Position]:
        return dict(self.positions)

    def get_position(self, symbol: str) -> Position | None:
        return self.positions.get(symbol)

    def get_pending_orders(self) -> list[OrderEvent]:
        return list(self.pending.values())

    def get_completed_trades(self) -> list[TradeRecord]:
        return list(self.completed_trades)

    def on_execution_event(self, cb: ExecutionCallback) -> None:
        self._callbacks.append(cb)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        self.execution_mode = mode

    def emit(self, ev: OrderEvent) -> None:
        for cb in self._callbacks:
            cb(ev)

    def on_bar(self, bar: MinuteBar) -> None:
        self.latest_prices[bar.symbol] = bar.close
        self._current_dt = bar.dt
        pos = self.positions.get(bar.symbol)
        if pos:
            pos.current_price = bar.close
            pos.high_water_mark = max(pos.high_water_mark, bar.high)
            pos.low_water_mark = (
                min(pos.low_water_mark, bar.low) if pos.low_water_mark > 0 else bar.low
            )

    def on_tick(self, tick: TickEvent) -> None:
        self.latest_prices[tick.symbol] = tick.price
        self._current_dt = tick.dt
        pos = self.positions.get(tick.symbol)
        if pos:
            pos.current_price = tick.price
            pos.high_water_mark = max(pos.high_water_mark, tick.price)
            pos.low_water_mark = (
                min(pos.low_water_mark, tick.price) if pos.low_water_mark > 0 else tick.price
            )

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        self.submitted_requests.append(req)
        if self.on_submit_hook is not None:
            self.on_submit_hook(req)
        oid = f"ord_{self._seq}"
        self._seq += 1
        dt = req.created_at or self._current_dt or datetime.now()

        if req.side == OrderSide.BUY and self.buy_outcomes.get(req.symbol) == OrderStatus.REJECTED:
            ev = OrderEvent(
                order_id=oid,
                symbol=req.symbol,
                side=req.side,
                status=OrderStatus.REJECTED,
                dt=dt,
                message="TEST_REJECT",
            )
            if self.emit_on_submit:
                self.emit(ev)
            return ev
        if req.side == OrderSide.BUY and self.buy_outcomes.get(req.symbol) == OrderStatus.PENDING:
            ev = OrderEvent(
                order_id=oid,
                symbol=req.symbol,
                side=req.side,
                status=OrderStatus.PENDING,
                requested_price=req.price or 0.0,
                requested_quantity=req.quantity,
                unfilled_quantity=req.quantity,
                submitted_at=dt,
                dt=dt,
                tag=req.tag,
            )
            self.pending[oid] = ev
            if self.emit_on_submit:
                self.emit(ev)
            return ev

        base = (
            req.price if (req.price and req.price > 0) else self.latest_prices.get(req.symbol, 0.0)
        )
        fill_p = (
            round_to_krx_tick(base * (1.0 + self.slippage_rate), "BUY", "ceil")
            if req.side == OrderSide.BUY
            else round_to_krx_tick(base * (1.0 - self.slippage_rate), "SELL", "floor")
        )
        amt = fill_p * req.quantity
        comm = amt * self.comm_rate
        tax = amt * self.tax_rate if req.side == OrderSide.SELL else 0.0
        net_pnl = 0.0
        if req.side == OrderSide.BUY:
            self.cash -= amt + comm
            self.positions[req.symbol] = Position(
                symbol=req.symbol,
                quantity=req.quantity,
                avg_price=fill_p,
                current_price=fill_p,
                entry_dt=dt,
            )
        else:
            self.cash += amt - comm - tax
            pos = self.positions.pop(req.symbol, None)
            if pos:
                gross = (fill_p - pos.avg_price) * pos.quantity
                net_pnl = gross - comm - tax - (pos.avg_price * pos.quantity * self.comm_rate)
                self.completed_trades.append(
                    TradeRecord(
                        len(self.completed_trades) + 1,
                        req.symbol,
                        pos.entry_dt or dt,
                        dt,
                        pos.avg_price,
                        fill_p,
                        pos.quantity,
                        "BUY",
                        gross,
                        net_pnl,
                        (fill_p - pos.avg_price) / pos.avg_price,
                        0.0,
                        req.tag,
                    )
                )
        ev = OrderEvent(
            order_id=oid,
            symbol=req.symbol,
            side=req.side,
            status=OrderStatus.FILLED,
            filled_price=fill_p,
            filled_quantity=req.quantity,
            cum_filled_quantity=req.quantity,
            commission=comm,
            tax=tax,
            net_pnl=net_pnl,
            dt=dt,
            tag=req.tag,
        )
        if self.emit_on_submit:
            self.emit(ev)
        return ev

    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        pend = self.pending.pop(order_id, None)
        if pend is None:
            return False
        ev = OrderEvent(
            order_id=order_id,
            symbol=pend.symbol,
            side=pend.side,
            status=OrderStatus.CANCELLED,
            cum_filled_quantity=pend.cum_filled_quantity,
            dt=self._current_dt,
        )
        self.emit(ev)
        return True

    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        if self.on_cancel_hook is not None:
            self.on_cancel_hook(symbol)
        ids = [oid for oid, o in self.pending.items() if symbol is None or o.symbol == symbol]
        for oid in ids:
            await self.cancel_order(oid, symbol or "")
        return ids

    async def sync_open_orders(self) -> list[OrderEvent]:
        return []


class _StubScanner(IScannerComponent):
    name = "stub_scanner"

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        if execution_mode is not None:
            self.execution_mode = execution_mode

    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        return None

    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        return False


class _StubEntry(IEntryComponent):
    name = "stub_entry"

    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        return None

    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        return None


class _StubExit(IExitComponent):
    name = "stub_exit"

    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        if execution_mode is not None:
            self.execution_mode = execution_mode

    def on_position_opened(self, position: Position) -> None:
        return None

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        return None


def make_v4_strategy(
    mode: ExecutionMode = "pessimistic",
    max_pos: int = 2,
    max_trades_per_day: int | None = None,
) -> CompositeStrategyV4:
    """Builds a minimal stub CompositeStrategyV4 decoupled from archived strategies."""
    scanner = _StubScanner()
    scanner.execution_mode = mode
    exit_policy = _StubExit()
    exit_policy.execution_mode = mode
    return CompositeStrategyV4(
        scanner=scanner,
        entry=_StubEntry(),
        exit_policy=exit_policy,
        total_capital=10_000_000.0,
        max_daily_positions=max_pos,
        base_slots=max_pos,
        max_trades_per_day=max_trades_per_day,
        execution_mode=mode,
    )
