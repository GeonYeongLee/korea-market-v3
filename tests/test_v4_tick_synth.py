"""Invariants for the deterministic 1m-bar -> tick converter (`tick_synth`)."""

from __future__ import annotations

from datetime import datetime, timedelta
from itertools import pairwise

import pytest

from core.krx_ticks import get_krx_tick_size
from v4.adapters.backtest.tick_synth import build_price_path, synthesize_ticks
from v4.adapters.kis.bar_accumulator import BarAccumulator
from v4.models import MinuteBar

T0 = datetime(2026, 12, 4, 9, 7)
PATHS = ("LHC", "HLC")


def _bar(o, h, l, c, vol=12_345, to=None, cum=None) -> MinuteBar:  # noqa: E741
    to = float(to if to is not None else int(c * vol))
    return MinuteBar(
        symbol="005930",
        dt=T0,
        open=o,
        high=h,
        low=l,
        close=c,
        volume=vol,
        turnover=to,
        cum_turnover=cum if cum is not None else to,
    )


CASES = [
    _bar(1_800, 1_830, 1_790, 1_815),  # 1 won band
    _bar(2_000, 2_050, 1_960, 2_020),  # crosses 2,000 (1 -> 5)
    _bar(4_950, 5_050, 4_900, 5_010),  # crosses 5,000 (5 -> 10)
    _bar(9_990, 10_050, 9_900, 10_020),
    _bar(19_900, 20_200, 19_800, 20_100),  # crosses 20,000 (10 -> 50)
    _bar(49_800, 50_300, 49_600, 50_100),  # crosses 50,000 (50 -> 100)
    _bar(99_900, 100_300, 99_700, 100_200),
    _bar(199_500, 200_500, 198_000, 200_000),  # crosses 200,000 (100 -> 500)
    _bar(7_500, 7_500, 7_500, 7_500, vol=7, to=52_500),  # degenerate H == L
    _bar(10_000, 10_000, 9_990, 9_990, vol=3, to=29_985),  # O==H, L==C, volume < ticks
    _bar(10_000, 10_100, 10_000, 10_100),  # O==L, C==H
]


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize("bar", CASES)
def test_round_trip_matches_bar_and_live_accumulator(bar, path):
    ticks = synthesize_ticks(bar, path)
    assert ticks
    assert sum(t.volume for t in ticks) == bar.volume
    assert sum(t.turnover for t in ticks) == bar.turnover
    acc = BarAccumulator()
    for t in ticks:
        assert acc.on_tick(t) is None
    closed = acc.flush_expired(T0 + timedelta(minutes=1, seconds=1))
    assert len(closed) == 1
    rb = closed[0].bar
    assert (rb.open, rb.high, rb.low, rb.close) == (bar.open, bar.high, bar.low, bar.close)
    assert rb.volume == bar.volume and rb.turnover == bar.turnover
    assert rb.dt == T0


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize("bar", CASES)
def test_monotonic_time_and_cumulative_turnover_within_minute(bar, path):
    ticks = synthesize_ticks(bar, path)
    for a, b in pairwise(ticks):
        assert a.dt < b.dt
        assert a.cum_turnover <= b.cum_turnover
    assert all(T0 < t.dt < T0 + timedelta(minutes=1) for t in ticks)
    n = len(ticks)
    assert ticks[0].dt == T0 + timedelta(microseconds=30_000_000 // n)


@pytest.mark.parametrize("path", PATHS)
def test_deterministic(path):
    bar = CASES[2]
    assert synthesize_ticks(bar, path) == synthesize_ticks(bar, path)


def test_vertex_order_and_no_duplicate_vertices():
    bar = _bar(10_000, 10_100, 9_900, 10_050)
    lhc = build_price_path(bar, "LHC")
    hlc = build_price_path(bar, "HLC")
    assert lhc.index(9_900) < lhc.index(10_100)
    assert hlc.index(10_100) < hlc.index(9_900)
    for seq in (lhc, hlc):
        assert seq[0] == 10_000 and seq[-1] == 10_050
        assert all(a != b for a, b in pairwise(seq))
        assert seq.count(10_100) == 1 and seq.count(9_900) == 1


def test_degenerate_bar_single_tick():
    ticks = synthesize_ticks(CASES[8], "LHC")
    assert len(ticks) == 1 and ticks[0].price == 7_500
    assert ticks[0].volume == 7


def test_zero_volume_bar_has_no_ticks():
    assert synthesize_ticks(_bar(5_000, 5_010, 4_990, 5_000, vol=0, to=0), "LHC") == []


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize(
    "bar",
    [CASES[1], CASES[2], CASES[4], CASES[5], CASES[7]],
)
def test_grid_matches_statutory_tick_size_across_band_boundaries(bar, path):
    seq = build_price_path(bar, path)
    for a, b in pairwise(seq):
        step = abs(b - a)
        lo = min(a, b)
        # Step size is the tick size of the lower price of the pair (legal quote grid).
        assert step == get_krx_tick_size(lo), (a, b)
        assert a % get_krx_tick_size(a - 1 if b < a else a) == 0
    assert 5_000 in build_price_path(_bar(4_990, 5_010, 4_990, 5_010), path)
    assert {4_995, 5_000, 5_010} <= set(build_price_path(_bar(4_995, 5_010, 4_995, 5_010), path))


def test_cumulative_rounding_split_exact_for_awkward_totals():
    bar = _bar(10_000, 10_100, 9_900, 10_050, vol=7, to=70_351)
    ticks = synthesize_ticks(bar, "LHC")
    assert sum(t.volume for t in ticks) == 7
    assert sum(t.turnover for t in ticks) == 70_351
    assert max(t.volume for t in ticks) - min(t.volume for t in ticks) <= 1
