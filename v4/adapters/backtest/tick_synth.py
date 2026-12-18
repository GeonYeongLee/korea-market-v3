"""
Deterministic 1-minute bar -> synthetic tick converter (pure function, no randomness).

Path models (vertex order inside the minute):
  - ``"LHC"``: O -> L -> H -> C (pessimistic for a held long position)
  - ``"HLC"``: O -> H -> L -> C (optimistic for a held long position)

Each leg walks the statutory KRX tick grid one tick at a time (no gaps), vertices appear
exactly once, ticks are evenly spaced in time ``(k + 0.5) / n * 60s`` and the bar's
volume / turnover is split with cumulative rounding so the sums match the bar exactly.
Zero-volume bars emit no ticks (a live feed has no ticks for them either).
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta

from core.krx_ticks import get_krx_tick_size
from v4.market_models import MinuteBar, TickEvent

PATH_PESSIMISTIC = "LHC"
PATH_OPTIMISTIC = "HLC"
_VALID_PATHS = (PATH_PESSIMISTIC, PATH_OPTIMISTIC)
MODE_TO_PATH = {"pessimistic": PATH_PESSIMISTIC, "optimistic": PATH_OPTIMISTIC}


def _step_up(price: float, tick_size_fn: Callable[[float], int]) -> float:
    return price + tick_size_fn(price)


def _step_down(price: float, tick_size_fn: Callable[[float], int]) -> float:
    # Tick size below the current price decides the step (5,000 -> 4,995, not 4,990).
    return price - tick_size_fn(price - 1)


def build_price_path(
    bar: MinuteBar,
    path: str = PATH_PESSIMISTIC,
    tick_size_fn: Callable[[float], int] = get_krx_tick_size,
) -> list[float]:
    """Gapless one-tick-per-step price sequence O -> (L,H | H,L) -> C; vertices not duplicated."""
    if path not in _VALID_PATHS:
        raise ValueError(f"Invalid tick path {path!r}; expected one of {_VALID_PATHS}")
    mid = (bar.low, bar.high) if path == PATH_PESSIMISTIC else (bar.high, bar.low)
    vertices = [bar.open, *mid, bar.close]
    seq: list[float] = [vertices[0]]
    for target in vertices[1:]:
        cur = seq[-1]
        while cur != target:
            if cur < target:
                cur = min(_step_up(cur, tick_size_fn), target)
            else:
                cur = max(_step_down(cur, tick_size_fn), target)
            seq.append(cur)
    return seq


def _split_int(total: int, n: int) -> list[int]:
    """Splits ``total`` into ``n`` integer parts via cumulative rounding (sum is exact)."""
    out: list[int] = []
    prev = 0
    for i in range(n):
        cum = (total * (i + 1) * 2 + n) // (2 * n)  # round-half-up(total * (i+1) / n)
        out.append(cum - prev)
        prev = cum
    return out


def _split_turnover(total: float, n: int) -> list[float]:
    """Cumulative-rounding split; integral KRW totals are split exactly in whole won."""
    if total <= 0.0:
        return [0.0] * n
    if float(total).is_integer():
        return [float(x) for x in _split_int(int(total), n)]
    cents = _split_int(round(total * 100), n)
    return [c / 100.0 for c in cents]


def synthesize_ticks(
    bar: MinuteBar,
    path: str = PATH_PESSIMISTIC,
    tick_size_fn: Callable[[float], int] = get_krx_tick_size,
    *,
    tr_id: str = "H0STCNT0",
    day_open: float = 0.0,
    prior_day_low: float = 0.0,
) -> list[TickEvent]:
    """
    Converts one 1-minute bar to a deterministic list of `TickEvent`s.

    `day_open` / `prior_day_low` (optional, causal values supplied by the feed) fill
    `krx_day_open` and a running `krx_day_low` (min of `prior_day_low` and the path so far).
    `cum_volume` / `cum_turnover` are cumulative from the bar's start (turnover is anchored
    to ``bar.cum_turnover - bar.turnover`` when the bar carries a cumulative value).
    """
    if bar.volume <= 0 or bar.open <= 0.0 or bar.high <= 0.0 or bar.low <= 0.0 or bar.close <= 0.0:
        return []
    prices = build_price_path(bar, path, tick_size_fn)
    n = len(prices)
    vols = _split_int(bar.volume, n)
    tos = _split_turnover(float(bar.turnover), n)
    base_cum_to = (bar.cum_turnover - bar.turnover) if bar.cum_turnover > 0.0 else 0.0
    minute = bar.dt.replace(second=0, microsecond=0)

    ticks: list[TickEvent] = []
    cum_v = 0
    cum_t = 0.0
    run_low = prior_day_low if prior_day_low > 0.0 else 0.0
    for k, px in enumerate(prices):
        cum_v += vols[k]
        cum_t += tos[k]
        run_low = px if run_low <= 0.0 else min(run_low, px)
        ts: datetime = minute + timedelta(microseconds=(2 * k + 1) * 30_000_000 // n)
        ticks.append(
            TickEvent(
                symbol=bar.symbol,
                dt=ts,
                price=px,
                volume=vols[k],
                turnover=tos[k],
                cum_turnover=base_cum_to + cum_t,
                cum_volume=cum_v,
                krx_day_open=day_open,
                krx_day_low=run_low,
                vwap=(cum_t / cum_v) if cum_v > 0 and cum_t > 0.0 else px,
                tr_id=tr_id,
            )
        )
    return ticks
