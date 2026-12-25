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
from typing import ClassVar

import pytest
from rich.console import Console

from tests.fakes_v4 import (
    AdvancingClock,
    FakeBroker,
    FakeConditionSearch,
    FakeFeed,
    FakeMarketData,
)
from v4.interfaces import (
    IBrokerPort,
    IClock,
    IConditionSearchPort,
    IMarketDataPort,
    IRealtimeFeedPort,
)
from v4.live_cli import (
    LiveAdapters,
    _resolve_wake_target_time,
    _wait_until_preopen,
    build_live_adapters,
    cmd_v4_live,
    run_v4_live_async,
)
from v4.models import (
    MinutePulseEvent,
    OrderEvent,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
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
        self.extra_calls: list[set[str] | None] = []

    async def scan_universe(
        self,
        as_of: datetime,
        max_candidates: int = 30,
        extra_symbols: set[str] | None = None,
    ):
        self.calls.append(as_of)
        self.extra_calls.append(set(extra_symbols) if extra_symbols else None)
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


def test_dry_run_sync_and_reconcile(tmp_path) -> None:
    # 1. Public get_positions() path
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

    assert set(feed.subscriptions) == {SYM, "000660"}
    assert feed.started is False and feed.stopped is False
    assert store.saved == []
    assert len(store.reconciled) == 1 and SYM in store.reconciled[0]

    # 2. Private-ledger broker path fills missing is_nxt_eligible and strategy_id
    priv_broker = _PrivateBroker(initial_capital=10_000_000.0)
    pos = _overnight_position(metadata={})
    priv_broker.positions[SYM] = pos
    priv_pend = OrderEvent(
        order_id="ord_1",
        symbol=SYM,
        side=OrderSide.SELL,
        status=OrderStatus.PENDING,
        dt=datetime(2026, 12, 7, 7, 55),
    )
    priv_broker.pending[priv_pend.order_id] = priv_pend

    async def _priv_sync() -> list[OrderEvent]:
        return [priv_pend]

    priv_broker.sync_open_orders = _priv_sync  # type: ignore[method-assign]
    priv_store = FakePositionStore()
    priv_adapters = _make_adapters(
        clock=AdvancingClock(datetime(2026, 12, 7, 7, 30, 0)),
        broker=priv_broker,
        feed=FakeFeed([]),
        position_store=priv_store,
        logs_dir=str(tmp_path),
    )

    asyncio.run(run_v4_live_async(_make_args(dry_run=True), adapters=priv_adapters))

    assert len(priv_store.reconciled) == 1 and SYM in priv_store.reconciled[0]
    assert pos.metadata["is_nxt_eligible"] is True
    assert priv_pend.strategy_id == "anchor_overnight"
    assert priv_broker._order_strategy_ids["ord_1"] == "anchor_overnight"

    # 3. `all` profile wires cleanly in live dry-run without errors
    all_feed = FakeFeed([])
    all_broker = FakeBroker(initial_capital=10_000_000.0)
    all_adapters = _make_adapters(
        clock=AdvancingClock(datetime(2026, 12, 7, 7, 30, 0)),
        broker=all_broker,
        feed=all_feed,
        position_store=FakePositionStore(),
        logs_dir=str(tmp_path),
    )
    asyncio.run(run_v4_live_async(_make_args(strategy="all", dry_run=True), adapters=all_adapters))
    assert all_feed.started is False


def _adapters_with_open_gap_events(
    tmp_path, clock_dt: datetime, *, krx_open_price: float
) -> tuple[FakeBroker, FakeFeed, FakePositionStore, AdvancingClock, LiveAdapters]:
    events: list[MinutePulseEvent | TickEvent] = [
        # Premarket pulse: enable_premarket=False -> no intervention at all.
        MinutePulseEvent(dt=datetime(2026, 12, 7, 8, 0, 0), is_minute_boundary=True),
        # First KRX regular-session tick records the open price; gap vs
        # avg_price (50,000 in _overnight_position) decides the exit.
        TickEvent(
            symbol=SYM,
            dt=datetime(2026, 12, 7, 9, 0, 5),
            price=krx_open_price,
            volume=100,
            cum_volume=100,
            turnover=krx_open_price * 100.0,
            cum_turnover=krx_open_price * 100.0,
            day_open=krx_open_price,
            krx_day_open=krx_open_price,
            krx_day_low=krx_open_price,
            tr_id="H0STCNT0",  # KRX regular-session tick ("H0UNCNT0" is NXT)
        ),
    ]
    if krx_open_price < 50_000.0:
        # gap < 0: held until open + 30m, then planned exit on the pulse.
        events.append(MinutePulseEvent(dt=datetime(2026, 12, 7, 9, 30, 0), is_minute_boundary=True))
    feed = FakeFeed(events)
    broker = FakeBroker(initial_capital=10_000_000.0)
    broker.positions[SYM] = _overnight_position()
    store = FakePositionStore()
    clock = AdvancingClock(clock_dt)
    adapters = _make_adapters(
        clock=clock, broker=broker, feed=feed, position_store=store, logs_dir=str(tmp_path)
    )
    return broker, feed, store, clock, adapters


def test_full_run_with_fakes_completes_and_persists(tmp_path) -> None:
    # gap < 0 branch (KRX open 49,000 < avg 50,000): the 09:00 tick records
    # the open, the position is held, and the 09:30 pulse fires the planned exit.
    broker, feed, store, _clock, adapters = _adapters_with_open_gap_events(
        tmp_path, datetime(2026, 12, 7, 8, 0, 0), krx_open_price=49_000.0
    )

    asyncio.run(
        run_v4_live_async(_make_args(nowait=True, anchor_hold_minutes=30), adapters=adapters)
    )

    assert feed.started is True and feed.stopped is True
    # SELL fill auto-unsubscribes the idle symbol (executor cleanup).
    assert SYM in feed.unsubscribed and SYM not in feed.subscriptions
    # 09:30 KRX_OPEN_GAP_NEG_HOLD_EXIT filled at the held current price -> closed.
    assert SYM not in broker.positions
    assert len(broker.submitted_requests) == 1
    req = broker.submitted_requests[0]
    assert req.side == OrderSide.SELL and req.exchange == "KRX"
    assert req.order_type == OrderType.MARKET and req.is_auction is False
    assert req.tag == "KRX_OPEN_GAP_NEG_HOLD_EXIT"
    assert len(broker.completed_trades) == 1
    trade = broker.completed_trades[0]
    assert trade.symbol == SYM
    assert trade.exit_reason == "KRX_OPEN_GAP_NEG_HOLD_EXIT"
    assert trade.exit_dt == datetime(2026, 12, 7, 9, 30, 0)
    # Overnight strategy -> position store saved (executor + run_v4_live_async).
    assert store.saved
    assert SYM not in store.saved[-1]


def test_full_run_waits_until_preopen_with_advancing_clock(tmp_path) -> None:
    # gap >= 0 branch (KRX open 51,000 >= avg 50,000): the 09:00 first KRX tick
    # decides the exit (KRX_OPEN_GAP_EXIT at the open) -- no premarket wake.
    broker, feed, _store, clock, adapters = _adapters_with_open_gap_events(
        tmp_path, datetime(2026, 12, 7, 7, 30, 0), krx_open_price=51_000.0
    )

    # nowait=False -> _resolve_wake_target_time returns market open (09:00,
    # enable_premarket=False even for carried NXT) and _wait_until_preopen
    # sleeps until 08:55, driven by AdvancingClock.sleep.
    asyncio.run(
        run_v4_live_async(
            _make_args(nowait=False, anchor_hold_minutes=30, anchor_premarket_exit=False),
            adapters=adapters,
        )
    )

    assert clock.now() >= datetime(2026, 12, 7, 8, 55, 0)
    assert clock.slept_total > 0
    assert len(broker.completed_trades) == 1
    assert broker.completed_trades[0].exit_reason == "KRX_OPEN_GAP_EXIT"
    assert broker.completed_trades[0].exit_dt == datetime(2026, 12, 7, 9, 0, 5)
    assert feed.started is True


def test_resolve_wake_target_time_matrix() -> None:
    strategies = build_v4_strategies(SimpleNamespace(strategy="anchor_overnight"))
    assert all(s.enable_premarket is True for s in strategies)

    # 1. Carried NXT position with premarket-enabled strategy wakes at 08:00
    b_nxt = FakeBroker()
    b_nxt.positions[SYM] = _overnight_position(metadata={})
    assert _resolve_wake_target_time(
        strategies, b_nxt, SessionSchedule(TODAY), _VendorMarketData(nxt_symbols={SYM})
    ) == time(8, 0)

    # 2. KRX-only position wakes at 09:00
    b_krx = FakeBroker()
    b_krx.positions["000660"] = _overnight_position(
        symbol="000660", metadata={"is_nxt_eligible": False}
    )
    assert _resolve_wake_target_time(
        strategies, b_krx, SessionSchedule(TODAY), _VendorMarketData(nxt_symbols=set())
    ) == time(9, 0)

    # 3. MarketData without `.venue` attribute falls back to 09:00
    b_no_venue = FakeBroker()
    b_no_venue.positions[SYM] = _overnight_position(metadata={})
    assert _resolve_wake_target_time(
        strategies, b_no_venue, SessionSchedule(TODAY), FakeMarketData()
    ) == time(9, 0)

    # 4. Non-premarket strategy wakes at 09:00 even for NXT positions
    intraday_strats = [
        SimpleNamespace(strategy_id="intraday_stub", allow_overnight=False, enable_premarket=False)
    ]
    b_intra = FakeBroker()
    b_intra.positions[SYM] = _overnight_position(strategy_id="intraday_stub")
    assert _resolve_wake_target_time(
        intraday_strats, b_intra, SessionSchedule(TODAY), _VendorMarketData(nxt_symbols={SYM})
    ) == time(9, 0)

    # 5. Late-open session (10:00) skips premarket wake
    b_late = FakeBroker()
    b_late.positions[SYM] = _overnight_position()
    assert _resolve_wake_target_time(
        strategies,
        b_late,
        SessionSchedule(TODAY, market_open_time=time(10, 0)),
        _VendorMarketData(nxt_symbols={SYM}),
    ) == time(10, 0)

    # 6. Premarket scanner (nxt_pm_panic_mr) wakes at 08:00 even with 0 holdings
    pm_scan_strats = build_v4_strategies(SimpleNamespace(strategy="nxt_pm_panic_mr"))
    assert _resolve_wake_target_time(
        pm_scan_strats, FakeBroker(), SessionSchedule(TODAY), FakeMarketData()
    ) == time(8, 0)


def test_wait_until_preopen_behavior() -> None:
    async def _run() -> None:
        past_clock = AdvancingClock(datetime(2026, 12, 7, 8, 56, 0))  # past 08:55 wake
        await _wait_until_preopen(past_clock, time(9, 0), Console())
        assert past_clock.slept_total == 0.0

        early_clock = AdvancingClock(datetime(2026, 12, 7, 7, 50, 0))
        await _wait_until_preopen(early_clock, time(9, 0), Console())
        assert early_clock.now() == datetime(2026, 12, 7, 8, 55, 0)
        assert early_clock.slept_total == pytest.approx(3900.0)

    asyncio.run(_run())


def test_cmd_v4_live_yes_gate_and_injection(tmp_path, monkeypatch) -> None:
    with pytest.raises(SystemExit) as exc:
        cmd_v4_live(SimpleNamespace(yes=False))
    assert exc.value.code == 1

    _broker, _feed, store, _clock, adapters = _adapters_with_open_gap_events(
        tmp_path, datetime(2026, 12, 7, 8, 0, 0), krx_open_price=51_000.0
    )
    broker = adapters.broker

    import v4.live_cli as live_cli

    monkeypatch.setattr(live_cli, "build_live_adapters", lambda a, s: adapters)
    cmd_v4_live(_make_args(yes=True, nowait=True, anchor_hold_minutes=30))
    assert len(broker.completed_trades) == 1
    assert broker.completed_trades[0].exit_reason == "KRX_OPEN_GAP_EXIT"
    assert store.saved


def test_full_run_default_hold_zero_exits_at_open_auction(tmp_path) -> None:
    """Unified default (hold_minutes=0) reserves KRX opening auction regardless of gap sign."""
    broker, _feed, _store, _clock, adapters = _adapters_with_open_gap_events(
        tmp_path, datetime(2026, 12, 7, 8, 55, 0), krx_open_price=49_000.0
    )
    asyncio.run(run_v4_live_async(_make_args(nowait=True), adapters=adapters))
    assert len(broker.completed_trades) == 1
    assert broker.completed_trades[0].exit_reason == "KRX_OPEN_AUCTION_RESERVE_EXIT"
    assert broker.submitted_requests[0].is_auction is True


# ---------------------------------------------------------------------------
# build_live_adapters smoke test (no network / token / subprocess)
# ---------------------------------------------------------------------------


class _NoNetworkRestClient:
    """Stand-in for KISRestClient: construction is recorded, ANY attribute
    access (method call) beyond construction fails loudly."""

    instances: ClassVar[list[_NoNetworkRestClient]] = []

    def __init__(self, cfg=None) -> None:
        self.cfg = cfg
        _NoNetworkRestClient.instances.append(self)

    def __getattr__(self, name: str):
        raise AssertionError(f"_NoNetworkRestClient.{name} accessed - real network path taken!")


class _RecordingBroker(FakeBroker):
    def __init__(
        self, cfg=None, client=None, clock=None, initial_capital=10_000_000.0, venue=None, **kw
    ) -> None:
        super().__init__(initial_capital=initial_capital, **kw)
        self.cfg = cfg
        self.client = client
        self.clock = clock
        self.venue = venue
        self.init_kwargs = {
            "cfg": cfg,
            "client": client,
            "clock": clock,
            "initial_capital": initial_capital,
            "venue": venue,
        }


class _RecordingConditionSearch(FakeConditionSearch):
    def __init__(self, client=None, venue=None, **kw) -> None:
        super().__init__()
        self.client = client
        self.venue = venue
        self.init_kwargs = {"client": client, "venue": venue, **kw}


class _RecordingThrottledConditionSearch(FakeConditionSearch):
    """Thin wrapper recording inner/min_turnover_fn but delegating to the fake inner."""

    instances: ClassVar[list[_RecordingThrottledConditionSearch]] = []

    def __init__(self, inner=None, min_turnover_fn=None, **kw) -> None:
        super().__init__()
        self.inner = inner
        self._inner = inner
        self.min_turnover_fn = min_turnover_fn
        self._min_turnover_fn = min_turnover_fn
        self.init_kwargs = {"inner": inner, "min_turnover_fn": min_turnover_fn, **kw}
        _RecordingThrottledConditionSearch.instances.append(self)

    async def poll_candidates(self, as_of, seq="0"):
        return await self.inner.poll_candidates(as_of, seq=seq)

    async def get_intraday_snapshot(self, symbol, as_of):
        return await self.inner.get_intraday_snapshot(symbol, as_of)

    async def get_recent_minute_bars(self, symbol, as_of, limit=30):
        return await self.inner.get_recent_minute_bars(symbol, as_of, limit=limit)


class _RecordingScreener(FakeScreener):
    def __init__(self, client=None, market_data=None, venue=None, **kw) -> None:
        super().__init__()
        self.client = client
        self.market_data = market_data
        self.venue = venue
        self.init_kwargs = {"client": client, "market_data": market_data, "venue": venue, **kw}


class _RecordingFeed(FakeFeed):
    def __init__(
        self, cfg=None, broker=None, clock=None, poll_interval_sec=0.0, venue=None, **kw
    ) -> None:
        super().__init__([])
        self.cfg = cfg
        self.broker = broker
        self.clock = clock
        self.poll_interval_sec = poll_interval_sec
        self.venue = venue
        self.init_kwargs = {
            "cfg": cfg,
            "broker": broker,
            "clock": clock,
            "poll_interval_sec": poll_interval_sec,
            "venue": venue,
        }


def _fake_market_data_factory(captured: list) -> type:
    class _FakeMarketDataAdapter(_VendorMarketData):
        def __init__(self, *a, **kw) -> None:
            super().__init__(nxt_symbols={SYM})
            captured.append(self)

    return _FakeMarketDataAdapter


def test_build_live_adapters_smoke_no_network(tmp_path, monkeypatch) -> None:
    import v4.live_cli as live_cli

    _NoNetworkRestClient.instances.clear()
    _RecordingThrottledConditionSearch.instances.clear()

    fake_cfg = SimpleNamespace(
        logs_dir=str(tmp_path),
        env="real",
        endpoints=SimpleNamespace(ws_url="wss://invalid.example"),
    )
    switch_calls: list[str] = []

    def _fake_switch_env(env: str):
        switch_calls.append(env)
        return fake_cfg

    market_data_instances: list = []
    # `settings` is a pydantic model: patch the method on the class, not the instance.
    monkeypatch.setattr(
        type(live_cli.settings), "switch_env", lambda self, env: _fake_switch_env(env)
    )
    monkeypatch.setattr(live_cli, "KISRestClient", _NoNetworkRestClient)
    monkeypatch.setattr(
        live_cli, "KisLiveClock", lambda: AdvancingClock(datetime(2026, 12, 7, 8, 0, 0))
    )
    monkeypatch.setattr(
        live_cli, "KisMarketDataAdapter", _fake_market_data_factory(market_data_instances)
    )
    monkeypatch.setattr(live_cli, "KisLiveBrokerAdapter", _RecordingBroker)
    monkeypatch.setattr(live_cli, "KisConditionSearchAdapter", _RecordingConditionSearch)
    monkeypatch.setattr(
        live_cli, "ThrottledConditionSearchAdapter", _RecordingThrottledConditionSearch
    )
    monkeypatch.setattr(live_cli, "KisScreenerAdapter", _RecordingScreener)
    monkeypatch.setattr(live_cli, "KisRealtimeFeed", _RecordingFeed)

    # --- Branch 1: anchor_overnight (has_overnight=True) -> screener built ---
    overnight_strats = build_v4_strategies(_make_args(strategy="anchor_overnight"))
    adapters = build_live_adapters(_make_args(strategy="anchor_overnight"), overnight_strats)

    assert switch_calls == ["real"]
    assert isinstance(adapters, LiveAdapters)
    assert isinstance(adapters.clock, IClock)
    assert isinstance(adapters.market_data, IMarketDataPort)
    assert isinstance(adapters.broker, IBrokerPort)
    assert isinstance(adapters.cond, IConditionSearchPort)
    assert isinstance(adapters.feed, IRealtimeFeedPort)
    assert adapters.screener is not None
    assert isinstance(adapters.screener, FakeScreener)

    # Venue identity: broker/cond/screener/feed all received market_data.venue (same object)
    venue = adapters.market_data.venue
    assert adapters.broker.venue is venue
    assert adapters.broker.init_kwargs["venue"] is venue
    assert adapters.broker.init_kwargs["client"] is adapters.rest_client
    assert adapters.broker.init_kwargs["clock"] is adapters.clock
    assert adapters.broker.init_kwargs["cfg"] is fake_cfg
    assert adapters.broker.init_kwargs["initial_capital"] == 10_000_000.0
    assert adapters.broker.get_positions() == {}
    assert adapters.broker.get_pending_orders() == []
    assert _RecordingThrottledConditionSearch.instances, "throttled wrapper must be constructed"
    throttled = _RecordingThrottledConditionSearch.instances[-1]
    assert adapters.cond is throttled
    assert isinstance(throttled.inner, FakeConditionSearch)
    assert throttled.inner.venue is venue
    # Mirrors build_live_adapters: first non-overnight strategy, else strategies[0]
    # (anchor_overnight-only builds have no intraday strategy -> fallback).
    intraday = next((s for s in overnight_strats if not s.allow_overnight), overnight_strats[0])
    assert throttled.min_turnover_fn == intraday.scanner.effective_min_turnover

    assert adapters.screener.venue is venue
    assert adapters.screener.client is adapters.rest_client
    assert adapters.screener.market_data is adapters.market_data

    assert adapters.feed.venue is venue
    assert adapters.feed.broker is adapters.broker
    assert adapters.feed.clock is adapters.clock
    assert adapters.feed.cfg is fake_cfg
    assert adapters.feed.poll_interval_sec == 0.0

    # JsonPositionStore is NOT patched: real path construction (no I/O on init)
    assert str(adapters.position_store.path).endswith("positions_ledger.json")
    assert adapters.position_store.path.parent == tmp_path

    # Zero network: FakeRestClient construction recorded, but no method/attr access
    assert len(_NoNetworkRestClient.instances) == 1
    assert _NoNetworkRestClient.instances[0].cfg is fake_cfg

    # --- Branch 2: non-overnight strategy (has_overnight=False) -> screener is None ---
    non_overnight_strats = [
        SimpleNamespace(
            allow_overnight=False,
            scanner=SimpleNamespace(effective_min_turnover=lambda: 0.0),
        )
    ]
    adapters2 = build_live_adapters(_make_args(strategy="anchor_overnight"), non_overnight_strats)

    assert adapters2.screener is None
    assert isinstance(adapters2.clock, IClock)
    assert isinstance(adapters2.broker, IBrokerPort)
    assert isinstance(adapters2.cond, IConditionSearchPort)
    assert isinstance(adapters2.feed, IRealtimeFeedPort)
    assert adapters2.broker.venue is adapters2.market_data.venue
    assert str(adapters2.position_store.path).endswith("positions_ledger.json")
    assert len(_NoNetworkRestClient.instances) == 2
    assert all(isinstance(c.cfg, SimpleNamespace) for c in _NoNetworkRestClient.instances)

    # --- Branch 3: intraday screener strategy (day2_gapdown: allow_overnight=False, uses_screener=True) ---
    d2_strats = [
        SimpleNamespace(
            allow_overnight=False,
            uses_screener=True,
            scanner=SimpleNamespace(uses_screener=True, effective_min_turnover=lambda: 0.0),
        )
    ]
    adapters3 = build_live_adapters(_make_args(strategy="day2_gapdown"), d2_strats)
    assert adapters3.screener is not None
    assert len(_NoNetworkRestClient.instances) == 3
