"""
Dependency-injection wiring tests for `v4/live_cli.run_v4_live_async`.

Exercises the live CLI with fully fake adapters (no network, no token
bootstrap, no real sleeps): dry-run short-circuit, full coordinator run with
an injected bundle, pre-open wake-time resolution, and the `--yes` guard.
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime, time
from types import SimpleNamespace

import pytest
from rich.console import Console

from tests.fakes_v4 import (
    AdvancingClock,
    FakeBroker,
    FakeConditionSearch,
    FakeFeed,
    FakeMarketData,
)
from v4.live_cli import (
    LiveAdapters,
    _resolve_wake_target_time,
    _wait_until_preopen,
    cmd_v4_live,
    run_v4_live_async,
)
from v4.models import (
    MinutePulseEvent,
    OrderEvent,
    OrderSide,
    OrderStatus,
    Position,
    SessionSchedule,
    SymbolFeatures,
)
from v4.ports_ext import IPositionStore, IScreenerPort
from v4.strategy.factory import build_v4_strategies

TODAY = date(2026, 12, 7)
SYM = "005930"


class _FakeVenue:
    def __init__(self, nxt_symbols: set[str] | None = None) -> None:
        self.nxt_symbols = nxt_symbols or set()

    def is_nxt(self, symbol: str) -> bool:
        return str(symbol).strip() in self.nxt_symbols


class _VendorMarketData(FakeMarketData):
    """FakeMarketData plus a `venue` stub (real adapter exposes `.venue`)."""

    def __init__(self, nxt_symbols: set[str] | None = None, **kwargs) -> None:
        super().__init__(**kwargs)
        self.venue = _FakeVenue(nxt_symbols)


class FakePositionStore(IPositionStore):
    def __init__(self) -> None:
        self.saved: list[dict[str, Position]] = []
        self.reconciled: list[dict[str, Position]] = []
        self.upserts: list[Position] = []
        self.removes: list[tuple[str, str]] = []

    def load(self) -> dict[str, Position]:
        return {}

    def save(self, positions: dict[str, Position]) -> None:
        self.saved.append(dict(positions))

    def upsert(self, position: Position) -> None:
        self.upserts.append(position)

    def remove(self, symbol: str, strategy_id: str = "") -> None:
        self.removes.append((symbol, strategy_id))

    def reconcile_with_broker_positions(
        self, broker_positions: dict[str, Position]
    ) -> dict[str, Position]:
        self.reconciled.append(dict(broker_positions))
        return broker_positions


class FakeScreener(IScreenerPort):
    def __init__(self, candidates=None) -> None:
        self.candidates = list(candidates or [])
        self.calls: list[datetime] = []

    async def scan_universe(self, as_of: datetime, max_candidates: int = 30):
        self.calls.append(as_of)
        return list(self.candidates)[:max_candidates]


class _PrivateBroker(FakeBroker):
    """FakeBroker additionally exposing the real broker's private ledgers."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self._positions = self.positions
        self._pending_orders = self.pending
        self._order_strategy_ids: dict[str, str] = {}


def _make_args(**overrides) -> SimpleNamespace:
    base = {
        "strategy": "anchor_overnight",
        "capital": 10_000_000.0,
        "poll_interval": 0.0,
        "dry_run": False,
        "nowait": True,
    }
    base.update(overrides)
    return SimpleNamespace(**base)


def _overnight_position(**overrides) -> Position:
    base = {
        "symbol": SYM,
        "quantity": 10,
        "avg_price": 50_000.0,
        "current_price": 50_000.0,
        "entry_dt": datetime(2026, 12, 4, 15, 20),  # prior day -> carried overnight
        "strategy_id": "anchor_overnight",
        "metadata": {"is_nxt_eligible": True},
    }
    base.update(overrides)
    return Position(**base)


def _make_adapters(
    *,
    clock: AdvancingClock,
    broker: FakeBroker,
    feed: FakeFeed,
    position_store: FakePositionStore,
    cond: FakeConditionSearch | None = None,
    screener: FakeScreener | None = None,
    market_data: _VendorMarketData | None = None,
    logs_dir: str = "logs-test",
) -> LiveAdapters:
    return LiveAdapters(
        cfg=SimpleNamespace(logs_dir=logs_dir),
        rest_client=SimpleNamespace(),
        clock=clock,
        market_data=market_data
        or _VendorMarketData(
            nxt_symbols={SYM},
            schedules={TODAY: SessionSchedule(TODAY)},
            features={SYM: SymbolFeatures(SYM, 0.03, 5_000_000_000.0, 48_000.0, True)},
            prev_closes={SYM: 48_000.0},
        ),
        broker=broker,
        cond=cond or FakeConditionSearch(),
        screener=screener if screener is not None else FakeScreener(),
        position_store=position_store,
        feed=feed,
    )


def _pending_buy(symbol: str) -> OrderEvent:
    return OrderEvent(
        order_id=f"ord_{symbol}",
        symbol=symbol,
        side=OrderSide.BUY,
        status=OrderStatus.PENDING,
        dt=datetime(2026, 12, 7, 7, 50),
    )


def test_dry_run_returns_after_protected_sync_without_starting_feed(tmp_path) -> None:
    broker = FakeBroker(initial_capital=10_000_000.0)
    broker.positions[SYM] = _overnight_position()
    pend = _pending_buy("000660")
    broker.pending[pend.order_id] = pend

    async def _sync() -> list[OrderEvent]:
        return [pend]

    broker.sync_open_orders = _sync  # type: ignore[method-assign]
    feed = FakeFeed([])
    store = FakePositionStore()
    clock = AdvancingClock(datetime(2026, 12, 7, 7, 30, 0))
    adapters = _make_adapters(
        clock=clock, broker=broker, feed=feed, position_store=store, logs_dir=str(tmp_path)
    )

    asyncio.run(run_v4_live_async(_make_args(dry_run=True, nowait=False), adapters=adapters))

    # Protected-symbols subscribe happens BEFORE the dry-run check (kept behavior).
    assert set(feed.subscriptions) == {SYM, "000660"}
    assert feed.started is False and feed.stopped is False
    assert store.saved == []  # no session run -> no ledger save
    # FakeBroker has no private ledgers -> reconcile block must be skipped safely.
    assert store.reconciled == []


def test_private_attr_reconcile_runs_when_broker_exposes_ledgers(tmp_path) -> None:
    broker = _PrivateBroker(initial_capital=10_000_000.0)
    pos = _overnight_position(metadata={})  # is_nxt_eligible missing -> venue fills it
    broker.positions[SYM] = pos
    pend = OrderEvent(
        order_id="ord_1",
        symbol=SYM,
        side=OrderSide.SELL,
        status=OrderStatus.PENDING,
        dt=datetime(2026, 12, 7, 7, 55),
    )
    broker.pending[pend.order_id] = pend

    async def _sync() -> list[OrderEvent]:
        return [pend]

    broker.sync_open_orders = _sync  # type: ignore[method-assign]
    feed = FakeFeed([])
    store = FakePositionStore()
    clock = AdvancingClock(datetime(2026, 12, 7, 7, 30, 0))
    adapters = _make_adapters(
        clock=clock, broker=broker, feed=feed, position_store=store, logs_dir=str(tmp_path)
    )

    asyncio.run(run_v4_live_async(_make_args(dry_run=True), adapters=adapters))

    assert len(store.reconciled) == 1 and SYM in store.reconciled[0]
    assert pos.metadata["is_nxt_eligible"] is True
    assert pend.strategy_id == "anchor_overnight"
    assert broker._order_strategy_ids["ord_1"] == "anchor_overnight"


def _adapters_with_pulse(
    tmp_path, clock_dt: datetime
) -> tuple[FakeBroker, FakeFeed, FakePositionStore, AdvancingClock, LiveAdapters]:
    pulse = MinutePulseEvent(dt=datetime(2026, 12, 7, 8, 0, 0), is_minute_boundary=True)
    feed = FakeFeed([pulse])
    broker = FakeBroker(initial_capital=10_000_000.0)
    broker.positions[SYM] = _overnight_position()
    store = FakePositionStore()
    clock = AdvancingClock(clock_dt)
    adapters = _make_adapters(
        clock=clock, broker=broker, feed=feed, position_store=store, logs_dir=str(tmp_path)
    )
    return broker, feed, store, clock, adapters


def test_full_run_with_fakes_completes_and_persists(tmp_path) -> None:
    broker, feed, store, _clock, adapters = _adapters_with_pulse(
        tmp_path, datetime(2026, 12, 7, 8, 0, 0)
    )

    asyncio.run(run_v4_live_async(_make_args(nowait=True), adapters=adapters))

    assert feed.started is True and feed.stopped is True
    # SELL fill auto-unsubscribes the idle symbol (executor cleanup).
    assert SYM in feed.unsubscribed and SYM not in feed.subscriptions
    # 08:00 NXT planned exit filled at +7% -> position closed, trade recorded.
    assert SYM not in broker.positions
    assert len(broker.submitted_requests) == 1
    req = broker.submitted_requests[0]
    assert req.side == OrderSide.SELL and req.exchange == "NXT"
    assert len(broker.completed_trades) == 1
    assert broker.completed_trades[0].symbol == SYM
    assert broker.completed_trades[0].net_pnl > 0
    # Overnight strategy -> position store saved (executor + run_v4_live_async).
    assert store.saved
    assert SYM not in store.saved[-1]


def test_full_run_waits_until_preopen_with_advancing_clock(tmp_path) -> None:
    broker, feed, _store, clock, adapters = _adapters_with_pulse(
        tmp_path, datetime(2026, 12, 7, 7, 30, 0)
    )

    # nowait=False -> _resolve_wake_target_time (NXT carried -> 08:00) and
    # _wait_until_preopen (target 07:55) driven by AdvancingClock.sleep.
    asyncio.run(run_v4_live_async(_make_args(nowait=False), adapters=adapters))

    assert clock.now() >= datetime(2026, 12, 7, 7, 55, 0)
    assert clock.slept_total > 0
    assert len(broker.completed_trades) == 1
    assert feed.started is True


def test_resolve_wake_target_time_premarket_nxt_position() -> None:
    strategies = build_v4_strategies(SimpleNamespace(strategy="anchor_overnight"))
    broker = FakeBroker()
    broker.positions[SYM] = _overnight_position(metadata={})  # no is_nxt metadata yet
    market_data = _VendorMarketData(nxt_symbols={SYM})
    session = SessionSchedule(TODAY)  # open 09:00

    assert _resolve_wake_target_time(strategies, broker, session, market_data) == time(8, 0)
    assert broker.positions[SYM].metadata["is_nxt_eligible"] is True


def test_resolve_wake_target_time_krx_only_position() -> None:
    strategies = build_v4_strategies(SimpleNamespace(strategy="anchor_overnight"))
    broker = FakeBroker()
    broker.positions["000660"] = _overnight_position(
        symbol="000660", metadata={"is_nxt_eligible": False}
    )
    market_data = _VendorMarketData(nxt_symbols=set())

    assert _resolve_wake_target_time(
        strategies, broker, SessionSchedule(TODAY), market_data
    ) == time(9, 0)


def test_resolve_wake_target_time_without_venue_attr() -> None:
    strategies = build_v4_strategies(SimpleNamespace(strategy="anchor_overnight"))
    broker = FakeBroker()
    broker.positions[SYM] = _overnight_position(metadata={})
    market_data = FakeMarketData()  # no `.venue` attribute at all

    assert _resolve_wake_target_time(
        strategies, broker, SessionSchedule(TODAY), market_data
    ) == time(9, 0)


def test_resolve_wake_target_time_non_premarket_strategy() -> None:
    strategies = build_v4_strategies(SimpleNamespace(strategy="all_weather"))
    broker = FakeBroker()
    broker.positions[SYM] = _overnight_position(strategy_id="all_weather")

    market_data = _VendorMarketData(nxt_symbols={SYM})
    assert _resolve_wake_target_time(
        strategies, broker, SessionSchedule(TODAY), market_data
    ) == time(9, 0)


def test_resolve_wake_target_time_late_open_session() -> None:
    strategies = build_v4_strategies(SimpleNamespace(strategy="anchor_overnight"))
    broker = FakeBroker()
    broker.positions[SYM] = _overnight_position()
    market_data = _VendorMarketData(nxt_symbols={SYM})
    session = SessionSchedule(TODAY, market_open_time=time(10, 0))

    assert _resolve_wake_target_time(strategies, broker, session, market_data) == time(10, 0)


def test_wait_until_preopen_already_past_wake_returns_immediately() -> None:
    async def _run() -> None:
        clock = AdvancingClock(datetime(2026, 12, 7, 8, 56, 0))  # past 08:55 wake
        await _wait_until_preopen(clock, time(9, 0), Console())
        assert clock.slept_total == 0.0

    asyncio.run(_run())


def test_wait_until_preopen_sleeps_until_wake() -> None:
    async def _run() -> None:
        clock = AdvancingClock(datetime(2026, 12, 7, 7, 50, 0))
        await _wait_until_preopen(clock, time(9, 0), Console())
        assert clock.now() == datetime(2026, 12, 7, 8, 55, 0)
        assert clock.slept_total == pytest.approx(3900.0)

    asyncio.run(_run())


def test_cmd_v4_live_without_yes_exits_1() -> None:
    args = SimpleNamespace(yes=False)
    with pytest.raises(SystemExit) as exc:
        cmd_v4_live(args)
    assert exc.value.code == 1


def test_cmd_v4_live_with_yes_runs_injected_adapters(tmp_path, monkeypatch) -> None:
    _broker, _feed, store, _clock, adapters = _adapters_with_pulse(
        tmp_path, datetime(2026, 12, 7, 8, 0, 0)
    )
    broker = adapters.broker

    import v4.live_cli as live_cli

    monkeypatch.setattr(live_cli, "build_live_adapters", lambda a, s: adapters)
    cmd_v4_live(_make_args(yes=True, nowait=True))
    assert len(broker.completed_trades) == 1
    assert store.saved
