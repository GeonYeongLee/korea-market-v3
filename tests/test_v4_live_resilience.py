"""
Resilience & Pacing Tests for Korea Market v4 Live Runner, TPS Pacing, Candidate Gate,
and Monotonic Bar Guards (Zero Network Calls).
Covers:
  - Dynamic KIS API TPS pacing (`compute_condition_poll_min_cycle_sec`, micro-burst spacing,
    `RateLimiter.acquire_count`, `KisConditionSearchAdapter.rest_call_count`, runner loop pacing).
  - Sequential condition-poll loop: non-blocking SL tick, exception survival, and P0-2 pending-BUY resume.
  - Candidate gate: non-NXT low-turnover skip, P1-4 `SNAPSHOT_UNAVAILABLE` deferral, `prev_close` caching.
  - P2-13/14: monotonic forming-bar & `BarAccumulator` past-minute tick/bar protection.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import date, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from config.settings import Settings
from core.rate_limiter import RateLimiter, compute_condition_poll_min_cycle_sec
from tests.fakes_v4 import (
    FakeBroker,
    FakeClock,
    FakeConditionSearch,
    FakeFeed,
    FakeMarketData,
    make_v4_strategy,
)
from v4.adapters.kis.bar_accumulator import BarAccumulator
from v4.adapters.kis.condition_search import KisConditionSearchAdapter
from v4.adapters.kis.venue import KisVenueResolver
from v4.candidate_gate import process_condition_candidates, run_screener_window
from v4.event_handlers import handle_bar_close, handle_minute_pulse
from v4.forming_bar import _merge_seeded_bar, update_forming_bar
from v4.interfaces import IAuditSink
from v4.models import (
    BarCloseEvent,
    ConditionCandidate,
    IntradaySnapshot,
    MarketEvent,
    MinuteBar,
    MinutePulseEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
)
from v4.risk import DailyRiskGuard
from v4.runner import UnifiedTradingRunner


class _RecordingAuditSink(IAuditSink):
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def emit(self, event_type: str, dt: datetime, symbol: str = "", **data: Any) -> None:
        self.events.append({"event": event_type, "dt": dt, "symbol": symbol, **data})

    def close(self) -> None:
        return None


def test_tps_pacing_formula_micro_burst_and_adapter_call_count() -> None:
    # REAL (14.0 TPS, 30% reserve -> 9.8 usable TPS, 1.05x safety) & VTS (1.8 TPS -> 1.26 usable)
    assert compute_condition_poll_min_cycle_sec(14.0, calls_in_cycle=1) == pytest.approx(1.05)
    assert compute_condition_poll_min_cycle_sec(14.0, calls_in_cycle=18) == pytest.approx(
        (18 / (14.0 * 0.70)) * 1.05, rel=1e-6
    )
    assert compute_condition_poll_min_cycle_sec(1.8, calls_in_cycle=1) == pytest.approx(1.05)
    assert compute_condition_poll_min_cycle_sec(1.8, calls_in_cycle=5) == pytest.approx(
        (5 / (1.8 * 0.70)) * 1.05, rel=1e-6
    )

    # 50ms micro-burst pacing & monotonic acquire_count (increments only on successful acquire)
    clock = [100.0]
    with patch("core.rate_limiter.time.monotonic", side_effect=lambda: clock[0]):
        limiter = RateLimiter(rate=14.0, capacity=3.0, min_interval_sec=0.05)
        assert limiter.acquire_count == 0
        assert limiter._try_acquire(1.0) == 0.0 and limiter.acquire_count == 1
        clock[0] = 100.01  # blocked by 50ms spacing even with tokens=2.0
        assert (
            limiter._try_acquire(1.0) == pytest.approx(0.04, abs=1e-6)
            and limiter.acquire_count == 1
        )
        clock[0] = 100.06
        limiter.acquire_sync(1.0)
        assert limiter.acquire_count == 2
        clock[0] = 100.12
        asyncio.run(limiter.acquire_async(1.0))
        assert limiter.acquire_count == 3

    # KisConditionSearchAdapter REST call accounting (+1 poll, +2 NXT snap, +1 J snap, +1 J bars, +2 J->UN bars)
    client = MagicMock()
    client.cfg = Settings(env="real")
    client.get_condition_search_result.return_value = [
        {
            "code": "005930",
            "name": "삼성전자",
            "open": "50000",
            "low": "49800",
            "price": "51000",
            "trade_amt": "1500000",
        }
    ]
    client.get_current_price.side_effect = lambda sym, m_div: {
        "stck_oprc": "50000",
        "stck_lwpr": "49800",
        "stck_hgpr": "51500",
        "stck_prpr": "51000",
        "acml_tr_pbmn": "3000000000",
        "acml_vol": "60000",
        "stck_sdpr": "49500",
    }
    client.get_today_minute_bars.side_effect = lambda sym, to_hour, m_div: (
        []
        if (sym == "000660" and m_div == "J")
        else [{"stck_cntg_hour": "090500", "cntg_vol": "10", "stck_prpr": "50000"}]
    )
    now_dt = datetime(2026, 11, 30, 9, 5, 0)
    real_ad = KisConditionSearchAdapter(
        client=client,
        venue=KisVenueResolver({"005930"}),
        rate_limiter=RateLimiter(rate=14.0, capacity=100.0),
    )
    vts_ad = KisConditionSearchAdapter(
        client=client,
        venue=KisVenueResolver({"005930"}),
        rate_limiter=RateLimiter(rate=1.8, capacity=100.0),
    )
    assert real_ad.compute_min_cycle_sec(18) == pytest.approx(
        compute_condition_poll_min_cycle_sec(14.0, 18)
    )
    assert vts_ad.compute_min_cycle_sec(5) == pytest.approx(
        compute_condition_poll_min_cycle_sec(1.8, 5)
    )

    async def _run_counts() -> None:
        await real_ad.poll_candidates(now_dt, seq="1")
        assert real_ad.rest_call_count == 1
        await real_ad.get_intraday_snapshot("005930", now_dt)
        assert real_ad.rest_call_count == 3
        await real_ad.get_intraday_snapshot("999990", now_dt)
        assert real_ad.rest_call_count == 4
        await real_ad.get_recent_minute_bars("005930", now_dt)
        assert real_ad.rest_call_count == 5
        await real_ad.get_recent_minute_bars("000660", now_dt)
        assert real_ad.rest_call_count == 7

    asyncio.run(_run_counts())


def _run_poll_cycles(
    cycles: list[tuple[float, int]], limiter_rate: float, poll_interval_sec: float = 1.05
) -> list[float]:
    now_dt = datetime(2026, 11, 30, 9, 5, 0)
    mono, recorded_sleeps, idx = [100.0], [], [0]

    class _PacedCondSearch(FakeConditionSearch):
        def __init__(self) -> None:
            super().__init__()
            self.rest_call_count = 0

        def compute_min_cycle_sec(self, calls_in_cycle: int = 1) -> float:
            return compute_condition_poll_min_cycle_sec(limiter_rate, calls_in_cycle=calls_in_cycle)

        async def poll_candidates(
            self, as_of: datetime, seq: str = "0"
        ) -> list[ConditionCandidate]:
            elapsed, calls = cycles[idx[0]]
            idx[0] += 1
            self.rest_call_count += calls
            mono[0] += elapsed
            return []

    runner_box: list[UnifiedTradingRunner] = []

    class _RecordingClock(FakeClock):
        async def sleep(self, seconds: float) -> None:
            recorded_sleeps.append(seconds)
            if idx[0] >= len(cycles):
                runner_box[0]._running = False

    runner = UnifiedTradingRunner(
        make_v4_strategy(mode="pessimistic", max_pos=2),
        _RecordingClock(now_dt),
        FakeMarketData(),
        _PacedCondSearch(),
        FakeFeed([]),
        FakeBroker(),
        DailyRiskGuard(),
        is_live_tick_driven=True,
        condition_poll_interval_sec=poll_interval_sec,
    )
    runner_box.append(runner)

    async def _exec() -> None:
        await runner._ensure_day_open(date(2026, 11, 30))
        runner._running = True
        with patch("v4.runner.pytime.monotonic", side_effect=lambda: mono[0]):
            await runner._condition_poll_loop()

    asyncio.run(_exec())
    return recorded_sleeps


def test_runner_condition_poll_loop_dynamic_tps_pacing() -> None:
    real_sleeps = _run_poll_cycles(
        cycles=[(0.25, 1), (1.60, 1), (0.50, 18)], limiter_rate=14.0, poll_interval_sec=1.05
    )
    assert real_sleeps == pytest.approx(
        [0.80, 0.05, compute_condition_poll_min_cycle_sec(14.0, 18) - 0.50], abs=1e-6
    )

    vts_sleeps = _run_poll_cycles(cycles=[(0.40, 5)], limiter_rate=1.8, poll_interval_sec=1.05)
    assert vts_sleeps == pytest.approx(
        [compute_condition_poll_min_cycle_sec(1.8, 5) - 0.40], abs=1e-6
    )


def test_runner_sequential_poll_loop_nonblocking_stoploss_and_exception_survival() -> None:
    t0, t1 = datetime(2026, 11, 30, 9, 2, 0), datetime(2026, 11, 30, 9, 2, 1)
    timeline: list[str] = []
    active_polls, max_concurrent, poll_count = 0, 0, 0
    poll_started, release_first_poll = asyncio.Event(), asyncio.Event()

    class _SeqCondSearch(FakeConditionSearch):
        async def poll_candidates(
            self, as_of: datetime, seq: str = "0"
        ) -> list[ConditionCandidate]:
            nonlocal active_polls, max_concurrent, poll_count
            poll_count += 1
            active_polls += 1
            max_concurrent = max(max_concurrent, active_polls)
            timeline.append(f"poll_start_{poll_count}")
            try:
                if poll_count == 1:
                    poll_started.set()
                    await release_first_poll.wait()
                elif poll_count == 2:
                    raise RuntimeError("transient poll boom")
                return []
            finally:
                timeline.append(f"poll_end_{poll_count}")
                active_polls -= 1

    class _RealSleepClock(FakeClock):
        async def sleep(self, seconds: float) -> None:
            if seconds <= 0.02:
                timeline.append("sleep")
            await asyncio.sleep(seconds)

    class _LiveTestFeed(FakeFeed):
        async def stream_events(self, start_date=None, end_date=None) -> AsyncIterator[MarketEvent]:
            yield MinutePulseEvent(dt=t0, is_minute_boundary=True)
            await asyncio.wait_for(poll_started.wait(), timeout=2.0)
            yield TickEvent("005930", t1, 9000.0, volume=100, turnover=900_000.0)
            release_first_poll.set()
            await asyncio.sleep(0.08)
            yield TickEvent(
                "BOOM", datetime(2026, 11, 30, 9, 2, 2), 10000.0, volume=10, turnover=100_000.0
            )
            yield TickEvent(
                "005930", datetime(2026, 11, 30, 9, 2, 3), 9000.0, volume=10, turnover=90_000.0
            )

    broker = FakeBroker()
    broker.positions["005930"] = Position(
        "005930", 10, 10000.0, 10000.0, entry_dt=datetime(2026, 11, 30, 9, 1, 0)
    )
    orig_on_tick = broker.on_tick

    def _on_tick_with_boom(tick: TickEvent) -> None:
        if tick.symbol == "BOOM":
            raise ValueError("handler boom")
        orig_on_tick(tick)

    broker.on_tick = _on_tick_with_boom  # type: ignore[method-assign]
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    strat.exit_policy.on_position_opened(broker.positions["005930"])

    sell_before_poll1_end = False

    def _on_submit(req: OrderRequest) -> None:
        nonlocal sell_before_poll1_end
        if req.symbol == "005930" and "poll_end_1" not in timeline:
            sell_before_poll1_end = True

    broker.on_submit_hook = _on_submit

    runner = UnifiedTradingRunner(
        strat,
        _RealSleepClock(t0),
        FakeMarketData(),
        _SeqCondSearch(),
        _LiveTestFeed([]),
        broker,
        DailyRiskGuard(),
        is_live_tick_driven=True,
        condition_poll_interval_sec=0.02,
    )
    trades = asyncio.run(runner.run())

    assert max_concurrent == 1 and sell_before_poll1_end is True
    assert len(trades) == 1 and trades[0].symbol == "005930"
    assert timeline[:6] == [
        "poll_start_1",
        "poll_end_1",
        "sleep",
        "poll_start_2",
        "poll_end_2",
        "sleep",
    ]


def test_condition_poll_loop_resumes_after_pending_buy_cancelled() -> None:
    """P0-2: _condition_poll_loop stays alive while slots are full with pending BUY and resumes after cancel."""
    t0 = datetime(2026, 11, 30, 9, 2, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=1)
    broker, cond = FakeBroker(), FakeConditionSearch()
    broker.buy_outcomes["111111"] = OrderStatus.PENDING
    cond.polls[t0] = []
    md = FakeMarketData(
        features={"222222": SymbolFeatures("222222", 0.05, 5e9, is_nxt_eligible=False)},
        prev_closes={"222222": 10000.0},
    )

    class _RealSleepClock(FakeClock):
        async def sleep(self, seconds: float) -> None:
            await asyncio.sleep(min(seconds, 0.01))

    cand_222 = ConditionCandidate(
        "222222",
        "NEXT_CAND",
        day_open=10200.0,
        krx_day_low=10150.0,
        krx_cum_turnover=5e9,
        current_price=10500.0,
        prev_close=10000.0,
        is_nxt_eligible=False,
        curr_bar_surge_ok=True,
        seq="0",
        as_of=t0,
    )
    runner_ref: list[UnifiedTradingRunner] = []

    class _ScenarioFeed(FakeFeed):
        async def stream_events(self, start_date=None, end_date=None) -> AsyncIterator[MarketEvent]:
            yield MinutePulseEvent(dt=t0, is_minute_boundary=True)
            strat._daily_trade_count = 1
            strat._active_positions.add("111111")
            strat._pending_buy_symbols.add("111111")
            await broker.submit_order(
                OrderRequest(
                    "111111", OrderSide.BUY, OrderType.LIMIT, 10, price=10000.0, created_at=t0
                )
            )
            await runner_ref[0].executor.drain_order_events()
            assert strat.is_entry_capacity_exhausted and "111111" in strat._pending_buy_symbols
            await asyncio.sleep(0.04)
            cond.polls[t0] = [cand_222]
            await broker.cancel_pending("111111")
            yield MinutePulseEvent(dt=t0, is_minute_boundary=False)
            await asyncio.sleep(0.05)

    feed = _ScenarioFeed([])
    runner = UnifiedTradingRunner(
        strat,
        _RealSleepClock(t0),
        md,
        cond,
        feed,
        broker,
        DailyRiskGuard(),
        is_live_tick_driven=True,
        condition_poll_interval_sec=0.01,
    )
    runner_ref.append(runner)
    asyncio.run(runner.run(start_date=t0.date(), end_date=t0.date()))
    assert "111111" not in strat._pending_buy_symbols
    assert (
        "222222" in strat._active_candidates
        and "222222" in feed.unsubscribed
        and len(cond.poll_calls) >= 1
    )


def test_condition_poll_loop_resumes_after_filled_slot_exits() -> None:
    """Slot refill: poll loop survives 2 filled slots and polls again after an exit."""
    t0 = datetime(2026, 11, 30, 9, 5, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2, max_trades_per_day=4)
    broker, cond = FakeBroker(), FakeConditionSearch()
    cond.polls[t0] = []
    md = FakeMarketData(
        features={"333333": SymbolFeatures("333333", 0.05, 5e9, is_nxt_eligible=False)},
        prev_closes={"333333": 10000.0},
    )

    class _RealSleepClock(FakeClock):
        async def sleep(self, seconds: float) -> None:
            await asyncio.sleep(min(seconds, 0.01))

    cand_333 = ConditionCandidate(
        "333333",
        "REFILL_CAND",
        day_open=10200.0,
        krx_day_low=10150.0,
        krx_cum_turnover=5e9,
        current_price=10500.0,
        prev_close=10000.0,
        is_nxt_eligible=False,
        curr_bar_surge_ok=True,
        seq="1",
        as_of=t0,
    )
    poll_calls_while_full: list[int] = []

    class _ScenarioFeed(FakeFeed):
        async def stream_events(self, start_date=None, end_date=None) -> AsyncIterator[MarketEvent]:
            yield MinutePulseEvent(dt=t0, is_minute_boundary=True)
            # Both slots filled by executed positions (no pending buys).
            strat._daily_trade_count = 2
            strat._active_positions.update({"111111", "222222"})
            assert strat.is_slot_full and not strat.is_daily_trading_completed
            await asyncio.sleep(0.04)
            poll_calls_while_full.append(len(cond.poll_calls))
            # One position exits, freeing a slot before the cutoff.
            cond.polls[t0] = [cand_333]
            strat._active_positions.discard("222222")
            yield MinutePulseEvent(dt=t0, is_minute_boundary=False)
            await asyncio.sleep(0.05)

    feed = _ScenarioFeed([])
    runner = UnifiedTradingRunner(
        strat,
        _RealSleepClock(t0),
        md,
        cond,
        feed,
        broker,
        DailyRiskGuard(),
        is_live_tick_driven=True,
        condition_poll_interval_sec=0.01,
    )
    asyncio.run(runner.run(start_date=t0.date(), end_date=t0.date()))
    assert poll_calls_while_full and len(cond.poll_calls) > poll_calls_while_full[0]
    assert "333333" in strat._active_candidates


def test_minute_pulse_keeps_and_restores_candidates_across_full_slots() -> None:
    """Full slots must not strand a qualified candidate; eviction is repaired."""
    t0 = datetime(2026, 11, 30, 9, 5, 0)
    t1 = datetime(2026, 11, 30, 9, 6, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2, max_trades_per_day=4)
    feed = FakeFeed([])
    runner = UnifiedTradingRunner(
        strat,
        FakeClock(t0),
        FakeMarketData(),
        FakeConditionSearch(),
        feed,
        FakeBroker(),
        DailyRiskGuard(),
        is_live_tick_driven=True,
        condition_poll_interval_sec=1.0,
    )

    async def _run() -> None:
        await runner._ensure_day_open(t0.date())
        for sym in ("111111", "222222", "333333"):
            await feed.subscribe(sym)
        strat._daily_trade_count = 2
        strat._active_positions.update({"111111", "222222"})
        strat._active_candidates.add("333333")
        assert strat.is_slot_full and not strat.is_daily_trading_completed

        # Pulse while both slots are full: candidate stays subscribed.
        await handle_minute_pulse(runner, MinutePulseEvent(dt=t0, is_minute_boundary=True))
        assert "333333" in feed.active_symbols()
        assert "333333" not in feed.unsubscribed

        # Simulate a WS eviction, then one slot frees: next pulse resubscribes.
        await feed.unsubscribe("333333")
        strat._active_positions.discard("222222")
        await handle_minute_pulse(runner, MinutePulseEvent(dt=t1, is_minute_boundary=True))
        assert "333333" in feed.active_symbols()
        assert "333333" in strat._active_candidates

    asyncio.run(_run())


def test_candidate_gate_resubscribes_active_candidate_missing_from_feed() -> None:
    """An active-but-unsubscribed candidate is resubscribed, not skipped forever."""
    t0 = datetime(2026, 11, 30, 9, 6, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2, max_trades_per_day=4)
    strat.on_day_open(
        t0.date(),
        features={"333333": SymbolFeatures("333333", 0.05, 5e9, is_nxt_eligible=False)},
        prev_closes={"333333": 10000.0},
        cash=10_000_000.0,
    )
    strat._daily_trade_count = 2
    strat._active_positions.add("111111")  # one slot free after an exit
    strat._active_candidates.add("333333")
    cond, feed = FakeConditionSearch(), FakeFeed([])
    cond.polls[t0] = [
        ConditionCandidate(
            "333333",
            "EVICTED_CAND",
            day_open=10200.0,
            krx_day_low=10150.0,
            krx_cum_turnover=5e9,
            current_price=10500.0,
            prev_close=10000.0,
            is_nxt_eligible=False,
            curr_bar_surge_ok=False,
            seq="1",
            as_of=t0,
        )
    ]

    asyncio.run(
        process_condition_candidates(
            strat, cond, feed, {}, {"333333": 10000.0}, t0, "1"
        )
    )
    assert "333333" in feed.active_symbols()
    assert "333333" in strat._active_candidates
    # Resubscription must not force same-bar re-qualification REST calls.
    assert cond.snapshot_calls == [] and cond.recent_bar_calls == []


def test_candidate_gate_snapshot_skip_defer_and_prev_close_caching() -> None:
    """Covers non-NXT low-turnover skip, P1-4 missing prev_close/day_open/day_low deferral, and prev_close cache."""
    as_of = datetime(2026, 11, 30, 9, 5, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    syms = ("111111", "222222", "333333", "444444", "555555")
    features = {s: SymbolFeatures(s, 0.05, 5e9, is_nxt_eligible=False) for s in syms}
    prev_closes: dict[str, float] = {"111111": 10000.0, "444444": 10000.0, "555555": 10000.0}
    strat.on_day_open(
        as_of.date(),
        session=SessionSchedule(as_of.date()),
        features=features,
        prev_closes=dict(prev_closes),
        cash=10_000_000.0,
    )
    cond, feed, audit = FakeConditionSearch(), FakeFeed([]), _RecordingAuditSink()

    cond.polls[as_of] = [
        ConditionCandidate(
            "111111",
            "LOW_TO",
            day_open=10200.0,
            krx_day_low=10150.0,
            krx_cum_turnover=1e8,
            current_price=10500.0,
            is_nxt_eligible=False,
            seq="1",
            as_of=as_of,
        ),
        ConditionCandidate(
            "222222",
            "NO_PC",
            day_open=10200.0,
            krx_day_low=10150.0,
            krx_cum_turnover=5e9,
            current_price=10500.0,
            is_nxt_eligible=False,
            seq="0",
            as_of=as_of,
        ),
        ConditionCandidate(
            "333333",
            "CACHE_PC",
            day_open=10200.0,
            krx_day_low=10150.0,
            krx_cum_turnover=1e8,
            current_price=10500.0,
            is_nxt_eligible=False,
            seq="1",
            as_of=as_of,
        ),
        ConditionCandidate(
            "444444",
            "NO_OPEN",
            day_open=0.0,
            krx_day_low=10100.0,
            krx_cum_turnover=5e9,
            current_price=10500.0,
            is_nxt_eligible=False,
            seq="0",
            as_of=as_of,
        ),
        ConditionCandidate(
            "555555",
            "NO_LOW",
            day_open=10200.0,
            krx_day_low=0.0,
            krx_cum_turnover=5e9,
            current_price=10500.0,
            is_nxt_eligible=False,
            seq="0",
            as_of=as_of,
        ),
    ]
    cond.snapshots["333333"] = IntradaySnapshot(
        "333333",
        as_of,
        10200.0,
        10150.0,
        10600.0,
        10500.0,
        1e8,
        10000,
        is_nxt_eligible=False,
        prev_close=10000.0,
    )

    asyncio.run(
        process_condition_candidates(
            strat, cond, feed, features, prev_closes, as_of, "1", audit_sink=audit
        )
    )

    assert "111111" not in cond.snapshot_calls and "111111" not in cond.recent_bar_calls
    reasons = {
        e["symbol"]: (e["passed"], e["reason"])
        for e in audit.events
        if e["event"] == "CANDIDATE_GATE"
    }
    for deferred_sym in ("222222", "444444", "555555"):
        assert reasons[deferred_sym] == (False, "SNAPSHOT_UNAVAILABLE")
        assert strat.scanner.is_disqualified(deferred_sym) is False
    assert strat._active_candidates == set() and feed.subscriptions == {}

    assert prev_closes["333333"] == pytest.approx(10000.0) and strat.scanner.get_prev_close(
        "333333"
    ) == pytest.approx(10000.0)
    cond.snapshot_calls.clear()
    cond.polls[as_of] = [cond.polls[as_of][2]]
    asyncio.run(
        process_condition_candidates(
            strat, cond, feed, features, prev_closes, as_of, "1", audit_sink=audit
        )
    )
    assert "333333" not in cond.snapshot_calls


def test_candidate_gate_rejects_0901_seq0_live_candidate_with_0900_only_bars() -> None:
    """11/30 regression: 09:01 seq='0' live candidate (curr_bar_surge_ok=None) with 09:00-only bars fails SAME_BAR_MISS."""
    as_of = datetime(2026, 11, 30, 9, 1, 5)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    features = {"005930": SymbolFeatures("005930", 0.06, 5e9, is_nxt_eligible=True)}
    prev_closes: dict[str, float] = {"005930": 10000.0}
    strat.on_day_open(
        as_of.date(),
        session=SessionSchedule(as_of.date()),
        features=features,
        prev_closes=dict(prev_closes),
        cash=10_000_000.0,
    )
    cond, feed, audit = FakeConditionSearch(), FakeFeed([]), _RecordingAuditSink()

    cond.polls[as_of] = [
        ConditionCandidate(
            "005930",
            "LEAK_GUARD",
            day_open=10200.0,
            krx_day_low=10150.0,
            krx_cum_turnover=5e9,
            current_price=10600.0,
            prev_close=10000.0,
            curr_bar_surge_ok=None,
            is_nxt_eligible=True,
            seq="0",
            as_of=as_of,
        )
    ]
    cond.recent_bars["005930"] = [
        MinuteBar(
            "005930",
            datetime(2026, 11, 30, 9, 0, 0),
            10200.0,
            10700.0,
            10150.0,
            10600.0,
            50000,
            turnover=5e9,
            cum_turnover=5e9,
        )
    ]

    asyncio.run(
        process_condition_candidates(
            strat, cond, feed, features, prev_closes, as_of, "0", audit_sink=audit
        )
    )

    assert "005930" in cond.recent_bar_calls
    gates = [e for e in audit.events if e["event"] == "CANDIDATE_GATE" and e["symbol"] == "005930"]
    assert len(gates) == 1 and gates[0]["passed"] is False and gates[0]["reason"] == "SAME_BAR_MISS"
    assert "005930" not in strat._active_candidates and "005930" not in feed.subscriptions


def test_monotonic_forming_bar_and_bar_accumulator_ignore_past_minutes() -> None:
    """P2-13/14: out-of-order past-minute ticks and seeded bars are ignored."""
    t_cur, t_old = datetime(2026, 11, 30, 9, 5, 10), datetime(2026, 11, 30, 9, 4, 55)
    forming: dict[str, MinuteBar] = {}
    b1 = update_forming_bar(
        forming, TickEvent("005930", t_cur, 10200.0, volume=10, turnover=102_000.0)
    )
    b2 = update_forming_bar(
        forming, TickEvent("005930", t_old, 9900.0, volume=50, turnover=495_000.0)
    )
    assert (
        b2 is b1
        and forming["005930"].dt == datetime(2026, 11, 30, 9, 5, 0)
        and forming["005930"].volume == 10
    )
    assert (
        _merge_seeded_bar(
            b1,
            MinuteBar(
                "005930", datetime(2026, 11, 30, 9, 4, 0), 9800.0, 9900.0, 9750.0, 9850.0, 100
            ),
        )
        is b1
    )

    acc = BarAccumulator()
    assert acc.on_tick(TickEvent("005930", t_cur, 10200.0, volume=10, turnover=102_000.0)) is None
    assert acc.on_tick(TickEvent("005930", t_old, 9900.0, volume=50, turnover=495_000.0)) is None
    flushed = acc.flush_expired(datetime(2026, 11, 30, 9, 6, 1))
    assert (
        len(flushed) == 1
        and flushed[0].bar.dt == datetime(2026, 11, 30, 9, 5, 0)
        and flushed[0].bar.volume == 10
    )


def test_bar_accumulator_separates_un_and_j_sources() -> None:
    """P0-1: bars built from `H0UNCNT0` (UN) ticks are tagged `kis_ws_un`
    and bars from `H0STCNT0` (J) ticks `kis_ws_j`, so UN-origin opens can
    never be recorded as the KRX auction open."""
    t0 = datetime(2026, 11, 30, 9, 0, 5)
    acc = BarAccumulator()
    assert acc.on_tick(TickEvent("005930", t0, 10200.0, volume=10, tr_id="H0UNCNT0")) is None
    assert acc.on_tick(TickEvent("000660", t0, 5500.0, volume=10, tr_id="H0STCNT0")) is None
    flushed = acc.flush_expired(datetime(2026, 11, 30, 9, 1, 1))
    sources = {ev.symbol: ev.bar.source for ev in flushed}
    assert sources == {"005930": "kis_ws_un", "000660": "kis_ws_j"}


def test_bar0_elevate_to_phase2_preserves_forming_bar_true_open() -> None:
    """P1: Bar 0 close merges REST-seeded forming_bar true open into elevate_to_phase2 center_sl."""
    m0 = datetime(2026, 11, 30, 9, 1, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    broker = FakeBroker()
    runner = UnifiedTradingRunner(
        strat,
        FakeClock(m0),
        FakeMarketData(),
        FakeConditionSearch(),
        FakeFeed([]),
        broker,
        DailyRiskGuard(),
        is_live_tick_driven=True,
    )

    async def _run() -> None:
        await runner._ensure_day_open(m0.date())
        pos = Position(
            "005930",
            10,
            avg_price=10400.0,
            current_price=10450.0,
            entry_dt=datetime(2026, 11, 30, 9, 1, 20),
        )
        strat.exit_policy.on_position_opened(pos)
        broker.positions["005930"] = pos
        strat._forming_bars["005930"] = MinuteBar(
            "005930",
            m0,
            open=10000.0,
            high=10450.0,
            low=9980.0,
            close=10450.0,
            volume=5000,
            turnover=51_000_000.0,
            cum_turnover=2_000_000_000.0,
        )
        ws_bar = MinuteBar(
            "005930",
            m0,
            open=10450.0,
            high=10460.0,
            low=10440.0,
            close=10460.0,
            volume=400,
            turnover=4_180_000.0,
            cum_turnover=2_004_180_000.0,
        )
        await handle_bar_close(
            runner, BarCloseEvent(symbol="005930", dt=datetime(2026, 11, 30, 9, 2, 1), bar=ws_bar)
        )

        assert pos.phase == 2
        assert pos.metadata["ref_bar"]["open"] == pytest.approx(10000.0)
        assert pos.metadata["ref_bar"]["high"] == pytest.approx(10460.0)
        assert pos.metadata["ref_bar"]["low"] == pytest.approx(9980.0)
        assert pos.stop_loss_price == pytest.approx(10230.0)  # ceil((10000+10460)/2), NOT 10460
        assert "005930" not in strat._forming_bars

    asyncio.run(_run())


def test_minute_pulse_preserves_candidates_while_buy_pending() -> None:
    """P2-1: handle_minute_pulse does not unsubscribe active candidates while a pending BUY holds the last slot."""
    t0 = datetime(2026, 11, 30, 9, 5, 0)
    strat = make_v4_strategy(mode="pessimistic", max_pos=1)
    feed = FakeFeed([])
    runner = UnifiedTradingRunner(
        strat,
        FakeClock(t0),
        FakeMarketData(),
        FakeConditionSearch(),
        feed,
        FakeBroker(),
        DailyRiskGuard(),
        is_live_tick_driven=True,
        condition_poll_interval_sec=1.0,
    )

    async def _run() -> None:
        await runner._ensure_day_open(t0.date())
        await feed.subscribe("111111")
        await feed.subscribe("222222")
        strat._daily_trade_count = 1
        strat._pending_buy_symbols.add("111111")
        strat._active_candidates.add("222222")
        assert strat.is_entry_capacity_exhausted

        await handle_minute_pulse(runner, MinutePulseEvent(dt=t0, is_minute_boundary=True))
        assert "222222" in feed.active_symbols()
        assert "222222" not in feed.unsubscribed

    asyncio.run(_run())


def test_screener_window_retries_until_close_on_transient_failures() -> None:
    """P1-2: screener retries are bounded by the window close (15:29 pulse),
    not a 3-attempt cap. `_screener_ran_today` is fixed only at window close
    or after planned entries are submitted; every failed/empty attempt
    emits a SCREENER_EMPTY audit event."""
    import argparse

    from v4.models import ScreenerCandidate
    from v4.strategy.factory import build_v4_strategies

    d = date(2026, 11, 30)
    strat = build_v4_strategies(
        argparse.Namespace(strategy="anchor_overnight", capital=10_000_000.0, slots=2),
        "pessimistic",
    )[0]
    strat.on_day_open(
        d, session=SessionSchedule(d, market_open_time=datetime(2026, 11, 30, 9, 0).time())
    )

    class _FlakyScreener:
        def __init__(self) -> None:
            self.calls = 0

        async def scan_universe(self, as_of=None, max_candidates=30):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("transient REST outage")
            if self.calls == 2:
                return []
            if self.calls == 3:
                return [
                    ScreenerCandidate(
                        "005930",
                        as_of=as_of,
                        turnover=100e9,
                        turnover_rank=1,
                        day_open=9_500.0,
                        day_high=10_100.0,
                        day_low=9_400.0,
                        current_price=10_000.0,
                        prev_close=9_000.0,
                        body_ret=5.26,
                        is_nxt_eligible=True,
                    )
                ]
            return []

    broker = FakeBroker()
    audit = _RecordingAuditSink()
    screener = _FlakyScreener()
    runner = UnifiedTradingRunner(
        strat,
        FakeClock(datetime(2026, 11, 30, 15, 20)),
        FakeMarketData(),
        FakeConditionSearch(),
        FakeFeed([]),
        broker,
        DailyRiskGuard(),
        is_live_tick_driven=True,
        screener=screener,  # type: ignore[arg-type]
        audit_sink=audit,
    )

    async def _run() -> None:
        await runner._ensure_day_open(d)
        # 15:20 exception -> not latched, audit emitted
        await run_screener_window(runner, MinutePulseEvent(datetime(2026, 11, 30, 15, 20)))
        assert runner._screener_ran_today is False
        # 15:21 empty -> not latched
        await run_screener_window(runner, MinutePulseEvent(datetime(2026, 11, 30, 15, 21)))
        assert runner._screener_ran_today is False
        # 15:22 all-rejected (body 5.26 < 5.5 gate) on non-empty valid snapshot -> latched
        await run_screener_window(runner, MinutePulseEvent(datetime(2026, 11, 30, 15, 22)))
        assert runner._screener_ran_today is True
        # When caller guards with `not runner._screener_ran_today`, 15:29 is skipped.
        assert runner._screener_attempts == 3

    asyncio.run(_run())
    assert screener.calls == 3
    empties = [e for e in audit.events if e["event"] == "SCREENER_EMPTY"]
    assert len(empties) == 3
    assert broker.submitted_requests == []  # nothing planned: day simply has no anchor buy


def test_clock_skew_bar0_protected_via_exec_time_and_ref_bar_floor() -> None:
    """Regression for 2026-12-15/16 live bug: lagged PC clock must not split Bar 0."""
    from datetime import timedelta

    from v4.adapters.kis.broker import KisLiveBrokerAdapter
    from v4.adapters.kis.broker_state import apply_ws_execution_notice
    from v4.event_handlers import handle_tick

    # (a) apply_ws_execution_notice prefers exchange exec_time when within 5 min
    client = MagicMock()
    clock_lagged = FakeClock(datetime(2026, 12, 16, 9, 6, 57))
    kis_broker = KisLiveBrokerAdapter(client=client, clock=clock_lagged, venue=KisVenueResolver(set()))
    ev_fill = apply_ws_execution_notice(
        kis_broker,
        {
            "order_no": "ORD_049480",
            "symbol": "049480",
            "side": "BUY",
            "qty": 733,
            "price": 2710.0,
            "exec_time": "090700",
        },
        clock_lagged.now(),
    )
    assert ev_fill is not None and ev_fill.dt == datetime(2026, 12, 16, 9, 7, 0)
    pos_kis = kis_broker.get_position("049480")
    assert pos_kis is not None and pos_kis.entry_dt == datetime(2026, 12, 16, 9, 7, 0)

    ev_stale = apply_ws_execution_notice(
        kis_broker,
        {
            "order_no": "ORD_STALE",
            "symbol": "005930",
            "side": "BUY",
            "qty": 10,
            "price": 50000.0,
            "exec_time": "110000",
        },
        clock_lagged.now(),
    )
    assert ev_stale is not None and ev_stale.dt == datetime(2026, 12, 16, 9, 6, 57)

    # (b) Even if broker stamps lagged entry_dt (09:06:57) without exec_time,
    # ref_bar["dt"] (09:07:00) keeps Bar 0 in Phase 1 on 09:07:xx ticks.
    d = date(2026, 12, 16)
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)

    class _LaggedFillBroker(FakeBroker):
        async def submit_order(self, req: OrderRequest):
            if req.side == OrderSide.BUY:
                # Simulate a REST fill stamped with lagged PC wall clock (09:06:57)
                req = OrderRequest(
                    symbol=req.symbol,
                    side=req.side,
                    order_type=req.order_type,
                    quantity=req.quantity,
                    price=req.price,
                    tag=req.tag,
                    created_at=datetime(2026, 12, 16, 9, 6, 57),
                    exchange=req.exchange,
                    is_auction=req.is_auction,
                    strategy_id=req.strategy_id,
                    asset_class=req.asset_class,
                )
            return await super().submit_order(req)

    broker = _LaggedFillBroker()
    feat_049480 = SymbolFeatures(
        "049480",
        prior_atr20_pct=0.085,
        prior_adto20=10_000_000_000.0,
        prev_close=2590.0,
    )
    runner = UnifiedTradingRunner(
        strat,
        FakeClock(datetime(2026, 12, 16, 9, 6, 57)),
        FakeMarketData(
            {d: SessionSchedule(d)},
            features={"049480": feat_049480},
            prev_closes={"049480": 2590.0},
        ),
        FakeConditionSearch(),
        FakeFeed([]),
        broker,
        DailyRiskGuard(),
        is_live_tick_driven=True,
    )

    async def _run() -> None:
        await runner._ensure_day_open(d)
        strat.scanner.register_day_open("049480", 2610.0, prev_close=2590.0)
        strat.entry.register_day_open("049480", 2610.0)
        strat._active_candidates.add("049480")

        t_entry = TickEvent(
            symbol="049480",
            dt=datetime(2026, 12, 16, 9, 7, 0),
            price=2710.0,
            volume=100,
            turnover=271_000.0,
            cum_turnover=900_000_000.0,
            day_open=2610.0,
            tr_id="H0STCNT0",
        )
        await handle_tick(runner, t_entry)
        pos = broker.get_position("049480")
        assert pos is not None and pos.phase == 1
        assert pos.entry_dt is not None and pos.entry_dt.minute == 7
        assert len([r for r in broker.submitted_requests if r.side == OrderSide.SELL]) == 0

        # 0.2s later, still inside 09:07 minute, price dips 1 tick to 2705: must NOT LOCKED_SL
        t_dip = TickEvent(
            symbol="049480",
            dt=datetime(2026, 12, 16, 9, 7, 0) + timedelta(seconds=1),
            price=2705.0,
            volume=50,
            turnover=135_250.0,
            cum_turnover=900_135_250.0,
            day_open=2610.0,
            tr_id="H0STCNT0",
        )
        await handle_tick(runner, t_dip)
        pos_after = broker.get_position("049480")
        assert pos_after is not None and pos_after.phase == 1
        assert len([r for r in broker.submitted_requests if r.side == OrderSide.SELL]) == 0

        # Bar 0 closes bullish at 09:07 (open=2710, close=2715 -> center_sl=2715); next minute 09:08 triggers LOCKED_SL
        await handle_bar_close(
            runner,
            BarCloseEvent(
                "049480",
                datetime(2026, 12, 16, 9, 7, 0),
                MinuteBar("049480", datetime(2026, 12, 16, 9, 7, 0), 2710.0, 2715.0, 2705.0, 2715.0, 500),
            ),
        )
        t_next = TickEvent(
            symbol="049480",
            dt=datetime(2026, 12, 16, 9, 8, 0),
            price=2705.0,
            volume=10,
            turnover=27_050.0,
            day_open=2610.0,
            tr_id="H0STCNT0",
        )
        await handle_tick(runner, t_next)
        sells = [r for r in broker.submitted_requests if r.side == OrderSide.SELL]
        assert len(sells) == 1 and sells[0].tag == "LOCKED_SL"

    asyncio.run(_run())


def test_bar_accumulator_flush_expired_compensates_fast_pc_clock() -> None:
    """PC clock +3s ahead of KRX must not prematurely flush the forming bar at KRX :58s."""
    acc = BarAccumulator()
    t_krx = datetime(2026, 12, 16, 9, 6, 58)
    t_wall = datetime(2026, 12, 16, 9, 7, 1)  # PC clock is 3s fast (delta = -3.0)
    assert acc.on_tick(TickEvent("049480", t_krx, 2710.0, volume=10), wall_dt=t_wall) is None
    assert acc.flush_expired(t_wall) == []
    # At wall 09:07:03.2, effective exchange time is 09:07:00.2 -> flushes 09:06 bar
    flushed = acc.flush_expired(datetime(2026, 12, 16, 9, 7, 3, 200_000))
    assert len(flushed) == 1 and flushed[0].bar.dt == datetime(2026, 12, 16, 9, 6, 0)
