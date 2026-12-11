"""Unit tests for v4/core/ports/* (100% line + branch coverage)."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, time
from typing import AsyncIterator, Dict, List, Mapping, Optional

import pytest

from v4.core.models import (
    AccountBalance,
    BarCloseEvent,
    ConditionCandidate,
    EntryIntent,
    EntrySignal,
    ExitSignal,
    HoldAction,
    IntradaySnapshot,
    MarketEvent,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
    TradeRecord,
)
from v4.core.ports import (
    BrokerCapabilities,
    DiscoveryMode,
    EngineDescriptor,
    EngineRunSummary,
    IAuditSink,
    IBrokerPort,
    IClock,
    IConditionSearchPort,
    IContractRollableFeed,
    IEntryComponent,
    IExitComponent,
    IFuturesFeatureTracker,
    IFuturesSizer,
    IFuturesStrategy,
    IMarketDataPort,
    IPositionStore,
    IRealtimeFeedPort,
    IScannerComponent,
    IScreenerPort,
    ISpotStrategy,
    ITradingEnginePlugin,
    MarketKind,
    NullAuditSink,
    SpotStrategyBlueprint,
)
from v4.core.rules import KrxEquityMarketRules


class _FakeClock(IClock):
    def __init__(self, dt: datetime) -> None:
        self._dt = dt

    def now(self) -> datetime:
        return self._dt

    def sync_time(self, dt: datetime) -> None:
        self._dt = dt

    async def sleep(self, seconds: float) -> None:
        return None


class _FakeStore(IPositionStore):
    def __init__(self) -> None:
        self.saved: Dict[str, Position] = {}

    def load(self) -> Dict[str, Position]:
        return dict(self.saved)

    def save(self, positions: Dict[str, Position]) -> None:
        self.saved = dict(positions)

    def upsert(self, position: Position) -> None:
        self.saved[position.symbol] = position

    def remove(self, symbol: str, strategy_id: str = "") -> None:
        self.saved.pop(symbol, None)

    def reconcile_with_broker_positions(self, broker_positions: Dict[str, Position]) -> Dict[str, Position]:
        return dict(broker_positions)


class _DummyBroker(IBrokerPort):
    def __init__(self) -> None:
        self._positions: Dict[str, Position] = {}
        self._pending: List[OrderEvent] = []
        self._trades: List[TradeRecord] = []
        self._sync_ok = True
        self._uncancellable: set[str] = set()
        self._open_check_ok = True
        self.locked_reason: str = ""
        self.submitted: List[OrderRequest] = []

    @property
    def broker_name(self) -> str:
        return "DUMMY"

    @property
    def account_id(self) -> str:
        return "acc1"

    @property
    def is_simulated(self) -> bool:
        return True

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities()

    def get_balance(self) -> AccountBalance:
        return AccountBalance(1000.0, 1000.0, dict(self._positions))

    def get_positions(self) -> Dict[str, Position]:
        return dict(self._positions)

    def get_position(self, symbol: str) -> Optional[Position]:
        return self._positions.get(symbol)

    def get_pending_orders(self) -> List[OrderEvent]:
        return list(self._pending)

    def get_completed_trades(self) -> List[TradeRecord]:
        return list(self._trades)

    def on_execution_event(self, cb) -> None:
        return None

    def on_bar(self, bar: MinuteBar) -> None:
        return None

    def on_tick(self, tick: TickEvent) -> None:
        return None

    @property
    def last_sync_orders_ok(self) -> bool:
        return self._sync_ok

    def _lock_new_entries(self, reason: str) -> None:
        self.locked_reason = reason

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def check_connectivity(self):
        return True, "ok"

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        self.submitted.append(req)
        self._positions.pop(req.symbol, None)
        return OrderEvent("o", req.symbol, req.side, OrderStatus.FILLED, is_entry=req.is_entry, reduce_only=req.reduce_only)

    async def cancel_order(self, order_id: str, symbol: str = "", qty: Optional[int] = None) -> bool:
        return order_id not in self._uncancellable

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        kept = []
        cancelled = []
        for o in self._pending:
            if o.order_id in self._uncancellable:
                kept.append(o)
            else:
                cancelled.append(o.order_id)
        self._pending = kept
        return cancelled

    async def is_order_still_open(self, order_id: str, symbol: str = ""):
        if not self._open_check_ok:
            return False, False
        return True, any(o.order_id == order_id for o in self._pending)


class _DefaultBaseBroker(IBrokerPort):
    """Minimal concrete broker NOT overriding base properties/methods to test IBrokerPort defaults."""

    broker_name = "BASE"
    account_id = "base"
    is_simulated = True

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities()

    def get_balance(self) -> AccountBalance:
        return AccountBalance(0.0, 0.0)

    def get_positions(self) -> Dict[str, Position]:
        return {}

    def get_position(self, symbol: str) -> Optional[Position]:
        return None

    def get_pending_orders(self) -> List[OrderEvent]:
        return []

    def get_completed_trades(self) -> List[TradeRecord]:
        return []

    def on_execution_event(self, cb) -> None:
        return None

    def on_bar(self, bar: MinuteBar) -> None:
        return None

    def on_tick(self, tick: TickEvent) -> None:
        return None

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def check_connectivity(self):
        return True, "ok"

    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        return OrderEvent("x", req.symbol, req.side, OrderStatus.FILLED)

    async def cancel_order(self, order_id: str, symbol: str = "", qty: Optional[int] = None) -> bool:
        return True

    async def cancel_pending(self, symbol: Optional[str] = None) -> List[str]:
        return []


class _MinimalCond(IConditionSearchPort):
    async def poll_candidates(self, as_of: datetime, seq: str = "0") -> List[ConditionCandidate]:
        return []

    async def get_intraday_snapshot(self, symbol: str, as_of: datetime) -> Optional[IntradaySnapshot]:
        return None

    async def get_recent_minute_bars(self, symbol: str, as_of: datetime, limit: int = 30) -> List[MinuteBar]:
        return []


class _MinimalFeed(IContractRollableFeed):
    def __init__(self) -> None:
        self.subs: List[str] = []

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def subscribe(self, symbol: str, venue_hint: Optional[Mapping] = None) -> bool:
        self.subs.append(symbol)
        return True

    async def unsubscribe(self, symbol: str) -> None:
        self.subs.remove(symbol)

    def active_symbols(self) -> List[str]:
        return list(self.subs)

    async def stream_events(self, start_date=None, end_date=None) -> AsyncIterator[MarketEvent]:
        if False:  # pragma: no cover - unreachable, yield makes async generator
            yield MinuteBar("x", datetime(2026, 1, 1), 1, 1, 1, 1, 1)

    def pin_contract(self, symbol_root: str, contract_month: str) -> None:
        return None

    def unpin_contract(self, symbol_root: str) -> None:
        return None

    async def refresh_contract_if_rolled(self, as_of=None) -> List[str]:
        return []


def test_clock_audit_and_broker_defaults() -> None:
    dt = datetime(2026, 12, 8, 9, 30)
    clk = _FakeClock(dt)
    assert clk.today() == date(2026, 12, 8)
    assert clk.time() == time(9, 30)

    sink = NullAuditSink()
    sink.emit("E", dt, "005930")
    sink.close()

    base = _DefaultBaseBroker()
    assert base.last_reconcile_ok is True
    assert base.last_sync_orders_ok is True
    assert base.realized_pnl == 0.0
    base.set_execution_mode("pessimistic")
    base.set_sim_tp_hint("005930", 100.0)
    assert base.resolve_contract("005930") == ("005930", "")
    base._lock_new_entries("test")
    req = OrderRequest("005930", OrderSide.BUY, OrderType.MARKET, 1)
    with pytest.raises(NotImplementedError):
        base.record_external_fill("o1", req, 100.0, dt)
    with pytest.raises(NotImplementedError):
        asyncio.run(base.submit_oco_orders([req]))
    with pytest.raises(NotImplementedError):
        asyncio.run(base.modify_order("o1"))

    async def _check_base() -> None:
        assert await base.sync_open_orders() == []
        rps = await base.query_remote_positions()
        assert rps.query_ok is True and rps.long_qty == {}
        assert await base.reconcile_positions(None) == {}
        assert await base.reconcile_positions(_FakeStore()) == {}
        assert await base.is_order_still_open("o1") == (True, False)
        assert await base.lookup_order_fill("o1") is None
        await base.settle_delay(0.0)

    asyncio.run(_check_base())


def test_broker_kill_switch_all_branches() -> None:
    async def _run() -> None:
        b = _DummyBroker()
        b._sync_ok = False
        res_fail = await b.emergency_kill_switch("FAIL")
        assert res_fail["ok"] is False and res_fail["aborted_reason"] == "SYNC_ORDERS_FAILED"

        b._sync_ok = True
        b._positions = {
            "005930": Position("005930", quantity=10, direction=1),
            "NQ": Position("NQ", quantity=2, direction=-1),
            "ES": Position("ES", quantity=0, direction=1),
            "UN": Position("UN", quantity=5, direction=1),
        }
        b._pending = [
            OrderEvent("o_can", "005930", OrderSide.SELL, OrderStatus.PENDING),
            OrderEvent("o_stuck", "UN", OrderSide.SELL, OrderStatus.PENDING),
        ]
        b._uncancellable.add("o_stuck")
        res_partial = await b.emergency_kill_switch("PARTIAL")
        assert res_partial["ok"] is False
        assert res_partial["uncancelled_symbols"] == ["UN"]
        assert sorted(res_partial["flattened"]) == ["005930", "NQ"]
        assert any(r.symbol == "NQ" and r.side == OrderSide.BUY and r.reduce_only and not r.is_entry for r in b.submitted)

        b._pending = [OrderEvent("o_q", "000660", OrderSide.BUY, OrderStatus.PENDING)]
        b._uncancellable.clear()
        b._open_check_ok = False
        b._positions = {"000660": Position("000660", quantity=3, direction=1)}
        res_qfail = await b.emergency_kill_switch("QFAIL")
        assert res_qfail["ok"] is False and res_qfail["uncancelled_symbols"] == ["000660"]

        b._positions = {"AAPL": Position("AAPL", quantity=1, direction=1)}
        res_ok = await b.emergency_kill_switch("CLEAN")
        assert res_ok["ok"] is True and res_ok["flattened"] == ["AAPL"]

        b._positions = {"AA": Position("AA", quantity=1, direction=1), "BB": Position("BB", quantity=1, direction=-1), "ZZ": Position("ZZ", quantity=0, direction=1)}
        rps = await b.query_remote_positions()
        assert rps.long_qty == {"AA": 1} and rps.short_qty == {"BB": 1}
        b._open_check_ok = True
        b._pending = [OrderEvent("op", "AA", OrderSide.SELL, OrderStatus.PENDING)]
        assert await b.is_order_still_open("op") == (True, True)

    asyncio.run(_run())


def test_feed_and_strategy_port_defaults() -> None:
    cond = _MinimalCond()
    assert cond.rest_call_count == 0
    assert cond.compute_min_cycle_sec(1) == 0.0

    feed = _MinimalFeed()
    feed.request_stop()
    assert feed.supports_rollover_rewarm() is False
    sub_res = asyncio.run(feed.subscribe_many(["005930", "000660"], {"005930": {"is_nxt_eligible": True}}))
    assert sub_res == {"005930": True, "000660": True}
    with pytest.raises(NotImplementedError):
        asyncio.run(feed.fetch_history("005930", 10))

    class _Scan(IScannerComponent):
        def on_day_open(self, *a, **kw): return None
        def on_bar(self, *a, **kw): return None
        def evaluate_candidate(self, *a, **kw): return False

    class _Ent(IEntryComponent):
        def on_day_open(self, *a, **kw): return None
        def evaluate_entry(self, *a, **kw): return None

    class _Exit(IExitComponent):
        def on_day_open(self, *a, **kw): return None
        def on_position_opened(self, pos): return None
        def evaluate_exit(self, pos, bar=None, tick=None): return None

    class _Trk(IFuturesFeatureTracker):
        def update(self, bar): return bar

    class _FStrat(IFuturesStrategy):
        def create_tracker(self): return _Trk()
        def on_bar_flat(self, bar, snapshot, ctx): return None
        def on_bar_position(self, bar, snapshot, position, ctx): return HoldAction()

    sc, en, ex = _Scan(), _Ent(), _Exit()
    sc.set_execution_mode("optimistic")
    assert sc.select_from_screener([]) == []
    assert sc.is_disqualified("X") is False and sc.get_reject_reason("X") == ""
    assert sc.get_day_open("X") is None and sc.get_prev_close("X") is None
    assert sc.register_day_open("X", 100.0) is None
    assert sc.effective_min_turnover("X") == 0.0
    assert sc.check_live_tick_mae("X", 100.0, 99.0) is False

    assert en.evaluate_screener_entry(ScreenerCandidate("X"), datetime(2026, 1, 1)) is None
    assert en.resolve_slot_notional(1, 100.0, 50.0) == 50.0
    assert en.register_day_open("X", 100.0) is None
    assert en.rollback_entered_symbol("X") is None

    assert ex.ambiguity_mode == "pessimistic"
    ex.ambiguity_mode = "optimistic"
    ex.set_execution_mode("pessimistic")
    ex.apply_fill_targets(Position("X", stop_loss_price=0.0))
    ex.apply_fill_targets(Position("X", stop_loss_price=100.0))
    ex.elevate_to_phase2(Position("X"))
    assert ex.compute_target_price(Position("X")) is None
    assert ex.planned_live_exit_actions({}, datetime(2026, 1, 1)) == []
    ex.rollback_live_exit("X", is_krx_open=True)

    bp = SpotStrategyBlueprint(
        strategy_id="s1", name="S1", discovery_mode=DiscoveryMode.CONDITION_SEARCH,
        scanner=sc, entry=en, exit_policy=ex, market_rules=KrxEquityMarketRules(),
    )
    assert bp.strategy_id == "s1"

    trk = _Trk()
    trk.reset()
    fs = _FStrat()
    assert fs.export_state() == {}
    fs.load_state({})
    fs.reset_session()

    desc = EngineDescriptor("p1", MarketKind.SPOT, "KR", "KR_EQUITY", "SIM", True)
    summary = EngineRunSummary("p1", MarketKind.SPOT, [], 0.0, 0, {})
    assert desc.market_kind == MarketKind.SPOT and summary.trade_count == 0
