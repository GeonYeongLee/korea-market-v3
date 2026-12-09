"""
Unit & Integration Tests for `TurnoverDeficitCooldownPolicy` and `ThrottledConditionSearchAdapter`.
Covers continuous deficit curve, NXT low-turnover snapshot throttling via `process_condition_candidates`,
self-invalidation on KRX volume surge, incomplete snapshot non-caching, immediate MAE breach guard,
intra-minute bar cooldown & minute-rollover invalidation, day rollover, and `live_cli` wiring.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, time, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from core.rate_limiter import RateLimiter
from tests.fakes_v4 import FakeConditionSearch, FakeFeed, make_v4_strategy
from v4.adapters.kis import ThrottledConditionSearchAdapter, TurnoverDeficitCooldownPolicy
from v4.candidate_gate import process_condition_candidates
from v4.live_cli import run_v4_live_async
from v4.models import (
    ConditionCandidate,
    IntradaySnapshot,
    MinuteBar,
    SessionSchedule,
    SymbolFeatures,
)


class _RecordingAuditSink:
    def __init__(self) -> None:
        self.events = []

    def emit(self, event_type: str, dt: datetime, symbol: str = "", **data) -> None:
        self.events.append({"event": event_type, "dt": dt, "symbol": symbol, **data})

    def close(self) -> None:
        return None


def test_turnover_deficit_cooldown_policy_continuous_curve() -> None:
    policy = TurnoverDeficitCooldownPolicy()
    eff_min = 500_000_000.0

    assert policy.snapshot_cooldown_sec(0.0, eff_min) == pytest.approx(20.0)
    assert policy.snapshot_cooldown_sec(35_000_000.0, eff_min) == pytest.approx(
        20.0 * (0.93**2)
    )  # ~17.298s
    assert policy.snapshot_cooldown_sec(250_000_000.0, eff_min) == pytest.approx(5.0)
    assert policy.snapshot_cooldown_sec(400_000_000.0, eff_min) == pytest.approx(0.8)
    assert policy.snapshot_cooldown_sec(450_000_000.0, eff_min) == pytest.approx(0.2)
    assert policy.snapshot_cooldown_sec(eff_min, eff_min) == 0.0
    assert policy.snapshot_cooldown_sec(eff_min * 1.5, eff_min) == 0.0
    assert policy.snapshot_cooldown_sec(100_000_000.0, 0.0) == 0.0
    assert policy.snapshot_cooldown_sec(float("nan"), eff_min) == pytest.approx(20.0)
    assert policy.snapshot_cooldown_sec(100_000_000.0, float("inf")) == 0.0

    # Strictly monotonically decreasing as cum_turnover approaches threshold
    samples = [
        policy.snapshot_cooldown_sec(frac * eff_min, eff_min)
        for frac in (0.0, 0.1, 0.3, 0.5, 0.8, 0.9, 1.0)
    ]
    assert all(samples[i] > samples[i + 1] for i in range(len(samples) - 1))


def test_nxt_low_turnover_gate_throttles_snapshots_and_emits_turnover_low() -> None:
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    t0 = datetime(2026, 12, 7, 9, 2, 0)
    features = {"029530": SymbolFeatures("029530", 0.05, 5_000_000_000.0, is_nxt_eligible=True)}
    prev_closes = {"029530": 40_000.0}
    strat.on_day_open(
        t0.date(),
        session=SessionSchedule(t0.date()),
        features=features,
        prev_closes=dict(prev_closes),
        cash=10_000_000.0,
    )

    inner = FakeConditionSearch()
    inner.rest_call_count = 0

    async def _snap(sym: str, as_of: datetime) -> IntradaySnapshot:
        inner.snapshot_calls.append(sym)
        inner.rest_call_count += 2  # UN + J
        return IntradaySnapshot(
            sym,
            as_of,
            41_500.0,
            41_250.0,
            42_000.0,
            41_800.0,
            35_000_000.0,
            850,
            is_nxt_eligible=True,
            prev_close=40_000.0,
        )

    inner.get_intraday_snapshot = _snap  # type: ignore[method-assign]
    throttled = ThrottledConditionSearchAdapter(
        inner=inner, min_turnover_fn=strat.scanner.effective_min_turnover
    )
    feed, audit = FakeFeed([]), _RecordingAuditSink()

    async def _run() -> None:
        # Poll once per second over 20s (at 35M/500M, cooldown ~17.30s -> 2 inner fetches instead of 20)
        for sec in range(20):
            ts = t0 + timedelta(seconds=sec)
            inner.polls[ts] = [
                ConditionCandidate(
                    "029530",
                    "NXT_LOW",
                    day_open=41_500.0,
                    krx_day_low=41_250.0,
                    krx_cum_turnover=20_000_000.0,
                    current_price=41_800.0,
                    is_nxt_eligible=True,
                    seq="1",
                    as_of=ts,
                )
            ]
            await process_condition_candidates(
                strat, throttled, feed, features, prev_closes, ts, "1", audit_sink=audit
            )

    asyncio.run(_run())

    assert len(inner.snapshot_calls) == 2
    assert throttled.snapshot_cache_hits == 18
    assert throttled.rest_call_count == 4  # 2 fetches * (UN + J)
    gates = [e for e in audit.events if e["event"] == "CANDIDATE_GATE" and e["symbol"] == "029530"]
    assert len(gates) == 1
    assert gates[0]["passed"] is False and gates[0]["reason"] == "TURNOVER_LOW"
    # Suppressed same-minute repeats are counted and carried on the next emitted event.
    assert "suppressed_count" not in gates[0]
    assert strat._suppressed_gate_count["029530"] == 19


def test_self_invalidation_on_sudden_krx_turnover_surge() -> None:
    inner = FakeConditionSearch()
    inner.snapshots["029530"] = IntradaySnapshot(
        "029530",
        datetime(2026, 12, 7, 9, 2, 0),
        41_500.0,
        41_250.0,
        42_000.0,
        41_800.0,
        35_000_000.0,
        850,
        is_nxt_eligible=True,
        prev_close=40_000.0,
    )
    throttled = ThrottledConditionSearchAdapter(
        inner=inner, min_turnover_fn=lambda _s: 500_000_000.0
    )

    t0 = datetime(2026, 12, 7, 9, 2, 0)
    t1 = t0 + timedelta(seconds=1)
    t2 = t0 + timedelta(seconds=2)
    t3 = t0 + timedelta(seconds=3)
    inner.polls[t0] = [
        ConditionCandidate(
            "029530",
            "NXT",
            day_open=41_500.0,
            krx_day_low=41_250.0,
            krx_cum_turnover=20_000_000.0,
            current_price=41_800.0,
            as_of=t0,
        )
    ]
    inner.polls[t2] = [
        ConditionCandidate(
            "029530",
            "NXT",
            day_open=41_500.0,
            krx_day_low=41_250.0,
            krx_cum_turnover=450_000_000.0,
            current_price=42_500.0,
            as_of=t2,
        )
    ]
    inner.polls[t3] = [
        ConditionCandidate(
            "029530",
            "NXT",
            day_open=41_500.0,
            krx_day_low=41_250.0,
            krx_cum_turnover=550_000_000.0,
            current_price=43_000.0,
            as_of=t3,
        )
    ]

    async def _run() -> None:
        await throttled.poll_candidates(t0, "1")
        await throttled.get_intraday_snapshot("029530", t0)
        assert len(inner.snapshot_calls) == 1

        # Within ~17.3s cooldown -> cache hit
        await throttled.get_intraday_snapshot("029530", t1)
        assert len(inner.snapshot_calls) == 1 and throttled.snapshot_cache_hits == 1

        # Fresh poll shows KRX turnover surged to 450M (cooldown shrinks to 0.2s < elapsed 2.0s -> immediate miss)
        await throttled.poll_candidates(t2, "1")
        inner.snapshots["029530"] = IntradaySnapshot(
            "029530",
            t2,
            41_500.0,
            41_250.0,
            42_500.0,
            42_500.0,
            470_000_000.0,
            11_000,
            is_nxt_eligible=True,
            prev_close=40_000.0,
        )
        snap2 = await throttled.get_intraday_snapshot("029530", t2)
        assert (
            len(inner.snapshot_calls) == 2
            and snap2 is not None
            and snap2.cum_turnover == 470_000_000.0
        )

        # Surged past threshold (550M >= 500M) -> cooldown 0.0 -> immediate fetch and no caching
        await throttled.poll_candidates(t3, "1")
        inner.snapshots["029530"] = IntradaySnapshot(
            "029530",
            t3,
            41_500.0,
            41_250.0,
            43_000.0,
            43_000.0,
            560_000_000.0,
            13_000,
            is_nxt_eligible=True,
            prev_close=40_000.0,
        )
        snap3 = await throttled.get_intraday_snapshot("029530", t3)
        assert (
            len(inner.snapshot_calls) == 3
            and snap3 is not None
            and snap3.cum_turnover == 560_000_000.0
        )
        assert "029530" not in throttled._snapshot_cache

    asyncio.run(_run())


def test_incomplete_snapshot_never_cached_and_negative_elapsed_misses() -> None:
    inner = FakeConditionSearch()
    throttled = ThrottledConditionSearchAdapter(
        inner=inner, min_turnover_fn=lambda _s: 500_000_000.0
    )
    t0 = datetime(2026, 12, 7, 9, 2, 0)

    async def _run() -> None:
        # None, missing day_open, missing day_low, missing prev_close must not be cached
        for idx, bad in enumerate(
            (
                None,
                IntradaySnapshot(
                    "111111",
                    t0,
                    0.0,
                    9900.0,
                    10200.0,
                    10100.0,
                    10_000_000.0,
                    1000,
                    prev_close=10000.0,
                ),
                IntradaySnapshot(
                    "111111",
                    t0,
                    10000.0,
                    0.0,
                    10200.0,
                    10100.0,
                    10_000_000.0,
                    1000,
                    prev_close=10000.0,
                ),
                IntradaySnapshot(
                    "111111",
                    t0,
                    10000.0,
                    9900.0,
                    10200.0,
                    10100.0,
                    10_000_000.0,
                    1000,
                    prev_close=0.0,
                ),
            )
        ):
            if bad is None:
                inner.snapshots.pop("111111", None)
            else:
                inner.snapshots["111111"] = bad
            await throttled.get_intraday_snapshot("111111", t0 + timedelta(seconds=idx))
            assert "111111" not in throttled._snapshot_cache
        assert len(inner.snapshot_calls) == 4

        # Valid low-turnover snapshot caches, but clock stepping backward triggers cache miss (not infinite hit)
        inner.snapshots["111111"] = IntradaySnapshot(
            "111111", t0, 10000.0, 9900.0, 10200.0, 10100.0, 10_000_000.0, 1000, prev_close=10000.0
        )
        await throttled.get_intraday_snapshot("111111", t0 + timedelta(seconds=10))
        await throttled.get_intraday_snapshot("111111", t0 + timedelta(seconds=8))
        assert len(inner.snapshot_calls) == 6 and throttled.snapshot_cache_hits == 0

    asyncio.run(_run())


def test_mae_breach_triggers_immediately_during_snapshot_cache() -> None:
    strat = make_v4_strategy(mode="pessimistic", max_pos=2)
    t0 = datetime(2026, 12, 7, 9, 2, 0)
    t1 = datetime(2026, 12, 7, 9, 2, 2)
    features = {"029530": SymbolFeatures("029530", 0.05, 5_000_000_000.0, is_nxt_eligible=True)}
    prev_closes = {"029530": 40_000.0}
    strat.on_day_open(
        t0.date(),
        session=SessionSchedule(t0.date()),
        features=features,
        prev_closes=dict(prev_closes),
        cash=10_000_000.0,
    )

    inner = FakeConditionSearch()
    inner.snapshots["029530"] = IntradaySnapshot(
        "029530",
        t0,
        41_500.0,
        41_250.0,
        42_000.0,
        41_800.0,
        35_000_000.0,
        850,
        is_nxt_eligible=True,
        prev_close=40_000.0,
    )
    inner.polls[t0] = [
        ConditionCandidate(
            "029530",
            "NXT",
            day_open=41_500.0,
            krx_day_low=41_250.0,
            krx_cum_turnover=20_000_000.0,
            current_price=41_800.0,
            is_nxt_eligible=True,
            seq="1",
            as_of=t0,
        )
    ]
    # Two seconds later, snapshot is served from cache, but fresh cand.krx_day_low breaches max_mae_pct (-1.2%)
    inner.polls[t1] = [
        ConditionCandidate(
            "029530",
            "NXT",
            day_open=41_500.0,
            krx_day_low=40_500.0,
            krx_cum_turnover=20_000_000.0,
            current_price=40_600.0,
            is_nxt_eligible=True,
            seq="1",
            as_of=t1,
        )
    ]

    throttled = ThrottledConditionSearchAdapter(
        inner=inner, min_turnover_fn=strat.scanner.effective_min_turnover
    )
    feed, audit = FakeFeed([]), _RecordingAuditSink()

    async def _run() -> None:
        await process_condition_candidates(
            strat, throttled, feed, features, prev_closes, t0, "1", audit_sink=audit
        )
        await process_condition_candidates(
            strat, throttled, feed, features, prev_closes, t1, "1", audit_sink=audit
        )

    asyncio.run(_run())
    assert len(inner.snapshot_calls) == 1
    assert throttled.snapshot_cache_hits == 1
    assert strat.scanner.is_disqualified("029530") is True
    assert [e["reason"] for e in audit.events if e["event"] == "CANDIDATE_GATE"] == [
        "TURNOVER_LOW",
        "MAE_BREACH",
    ]


def test_recent_minute_bars_cooldown_minute_rollover_limit_empty_and_day_reset() -> None:
    inner = FakeConditionSearch()
    t0 = datetime(2026, 12, 7, 9, 2, 50)
    bar = MinuteBar(
        "136540",
        datetime(2026, 12, 7, 9, 2, 0),
        13_650.0,
        13_800.0,
        13_600.0,
        13_700.0,
        1000,
        turnover=13_700_000.0,
        cum_turnover=520_000_000.0,
    )
    inner.recent_bars["136540"] = [bar]
    throttled = ThrottledConditionSearchAdapter(
        inner=inner,
        min_turnover_fn=lambda _s: 500_000_000.0,
        policy=TurnoverDeficitCooldownPolicy(minute_bars_cooldown_sec=3.0),
    )

    async def _run() -> None:
        res1 = await throttled.get_recent_minute_bars("136540", t0, limit=30)
        res1.clear()  # Mutating returned list must not corrupt cached tuple
        res2 = await throttled.get_recent_minute_bars("136540", t0 + timedelta(seconds=2), limit=30)
        assert (
            len(res2) == 1 and len(inner.recent_bar_calls) == 1 and throttled.bars_cache_hits == 1
        )

        # Larger limit misses cache and refreshes (fetched_at becomes t0 + 2s)
        await throttled.get_recent_minute_bars("136540", t0 + timedelta(seconds=2), limit=60)
        assert len(inner.recent_bar_calls) == 2

        # Cooldown expiry (3s from t0 + 2s -> t0 + 5s) misses cache
        await throttled.get_recent_minute_bars("136540", t0 + timedelta(seconds=5), limit=30)
        assert len(inner.recent_bar_calls) == 3

        # Minute rollover (09:02:59 -> 09:03:00) immediately invalidates even within 3s
        await throttled.get_recent_minute_bars("136540", datetime(2026, 12, 7, 9, 2, 59), limit=30)
        assert len(inner.recent_bar_calls) == 4
        await throttled.get_recent_minute_bars("136540", datetime(2026, 12, 7, 9, 3, 0), limit=30)
        assert len(inner.recent_bar_calls) == 5

        # Empty bars are never cached
        inner.recent_bars["999999"] = []
        assert await throttled.get_recent_minute_bars("999999", t0, limit=30) == []
        assert (
            await throttled.get_recent_minute_bars("999999", t0 + timedelta(seconds=1), limit=30)
            == []
        )
        assert inner.recent_bar_calls.count("999999") == 2

        # Day rollover clears both snapshot and bar caches
        inner.snapshots["029530"] = IntradaySnapshot(
            "029530",
            t0,
            41_500.0,
            41_250.0,
            42_000.0,
            41_800.0,
            35_000_000.0,
            850,
            is_nxt_eligible=True,
            prev_close=40_000.0,
        )
        await throttled.get_intraday_snapshot("029530", datetime(2026, 12, 7, 9, 3, 0))
        next_day = datetime(2026, 12, 8, 9, 3, 1)
        await throttled.get_intraday_snapshot("029530", next_day)
        assert inner.snapshot_calls.count("029530") == 2
        assert "136540" not in throttled._bars_cache

    asyncio.run(_run())


def test_operational_delegation_and_live_cli_wiring() -> None:
    limiter = RateLimiter(rate=12.0, capacity=2.0)
    inner = MagicMock()
    inner.rest_call_count = 7
    inner.limiter = limiter
    inner.compute_min_cycle_sec.return_value = 1.65

    throttled = ThrottledConditionSearchAdapter(
        inner=inner, min_turnover_fn=lambda _s: 500_000_000.0
    )
    assert throttled.rest_call_count == 7
    assert throttled.limiter is limiter
    assert throttled.compute_min_cycle_sec(3) == 1.65
    inner.compute_min_cycle_sec.assert_called_once_with(3)
    throttled.set_market_open_time(time(10, 0))
    inner.set_market_open_time.assert_called_once_with(time(10, 0))

    # Dry-run wiring check on v4/live_cli.py
    captured_cond = []

    class _FakeRunner:
        def __init__(self, **kwargs) -> None:
            captured_cond.append((kwargs["strategy"], kwargs["condition_search"]))

    fake_broker = MagicMock()
    fake_broker._positions = {}
    fake_broker._pending_orders = {}
    fake_broker.get_positions.return_value = {}
    fake_broker.sync_open_orders = AsyncMock(return_value=[])

    fake_md = MagicMock()
    fake_md.venue = MagicMock()
    fake_md.get_session_schedule = AsyncMock(
        return_value=SessionSchedule(datetime(2026, 12, 7).date())
    )

    fake_feed = MagicMock()
    fake_feed.subscribe = AsyncMock(return_value=True)
    fake_feed.stop = AsyncMock(return_value=None)

    fake_coord = MagicMock()
    fake_coord.run = AsyncMock(return_value=[])

    with (
        patch("v4.live_cli.telemetry.setup_file_logging"),
        patch("v4.live_cli.telemetry.flush"),
        patch("v4.live_cli.KISRestClient", return_value=MagicMock(limiter=limiter)),
        patch("v4.live_cli.KisMarketDataAdapter", return_value=fake_md),
        patch("v4.live_cli.KisLiveBrokerAdapter", return_value=fake_broker),
        patch("v4.live_cli.KisRealtimeFeed", return_value=fake_feed),
        patch("v4.live_cli.JsonPositionStore", return_value=MagicMock()),
        patch("v4.live_cli.JsonlAuditSink", return_value=MagicMock()),
        patch(
            "v4.live_cli.UnifiedTradingRunner",
            side_effect=lambda *a, **kw: _FakeRunner(**kw) or MagicMock(),
        ),
        patch("v4.live_cli.PortfolioCoordinator", return_value=fake_coord),
    ):
        args = SimpleNamespace(
            strategy="combined", capital=10_000_000.0, poll_interval=0.0, dry_run=False, nowait=True
        )
        asyncio.run(run_v4_live_async(args))

    assert len(captured_cond) == 2
    intraday_strat, cond_port = captured_cond[0]
    assert isinstance(cond_port, ThrottledConditionSearchAdapter)
    assert cond_port._min_turnover_fn == intraday_strat.scanner.effective_min_turnover
