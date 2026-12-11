"""Unit tests for minute-bar -> synthetic KRX tick interpolation."""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from adapters.sim.spot.tick_synthesizer import synthesize_ticks, tick_price_path
from core.models import MinuteBar
from core.rules import get_krx_tick_size

KST = ZoneInfo("Asia/Seoul")


def _bar(**kw) -> MinuteBar:
    base = dict(
        symbol="005930",
        dt=datetime(2026, 12, 1, 9, 1, tzinfo=KST),
        open=70000.0, high=71000.0, low=69000.0, close=70500.0,
        volume=1000, turnover=70_000_000.0, vwap=70000.0,
    )
    base.update(kw)
    return MinuteBar(**base)


def test_path_visits_adverse_extreme_first_pessimistic() -> None:
    path = tick_price_path(_bar(), "pessimistic", 64)
    assert path[0] == 70000.0
    assert path[-1] == 70500.0
    assert max(path) == 71000.0 and min(path) == 69000.0
    assert path.index(69000.0) < path.index(71000.0)


def test_path_visits_favorable_extreme_first_optimistic() -> None:
    path = tick_price_path(_bar(), "optimistic", 64)
    assert path.index(71000.0) < path.index(69000.0)


def test_path_respects_max_ticks_and_krx_granularity() -> None:
    path = tick_price_path(_bar(open=1000.0, high=3000.0, low=500.0, close=2000.0), "pessimistic", 16)
    assert len(path) <= 17
    for px in path:
        assert px % get_krx_tick_size(px) == 0


def test_volume_turnover_totals_preserved_and_cum_monotonic() -> None:
    bar = _bar()
    ticks = synthesize_ticks(bar, cum_turnover_before=5_000_000.0, cum_volume_before=12345)
    assert sum(t.volume for t in ticks) == bar.volume
    assert abs(sum(t.turnover for t in ticks) - bar.turnover) < 1e-6
    assert ticks[-1].cum_volume == 12345 + bar.volume
    assert abs(ticks[-1].cum_turnover - (5_000_000.0 + bar.turnover)) < 1e-6
    cums = [t.cum_turnover for t in ticks]
    assert cums == sorted(cums)
    assert ticks[-1].regular_day_low == bar.low
    assert all(t.venue_metadata.get("synthetic_tick") for t in ticks)


def test_synthetic_ticks_stay_within_bar_minute() -> None:
    bar = _bar()
    ticks = synthesize_ticks(bar, max_ticks_per_bar=8)
    assert all(t.dt.replace(second=0, microsecond=0) == bar.dt for t in ticks)
    assert ticks[0].dt == bar.dt
