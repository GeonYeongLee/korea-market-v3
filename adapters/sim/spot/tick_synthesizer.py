"""Deterministic minute-bar -> synthetic tick converter (KRX tick interpolation).

Path follows the dual-bounds convention: pessimistic walks O->L->H->C so the
adverse extreme is visited first, optimistic walks O->H->L->C. Each leg is
interpolated at statutory KRX tick increments so every intermediate fill level
exists as its own synthetic tick. When the leg would exceed
``max_ticks_per_bar`` it falls back to an even split capped at the remaining
budget, each price still snapped to the nearest valid KRX tick.

Volume / turnover are split across legs proportionally to leg price range and
corrected so per-bar totals match the source bar exactly.
``cum_turnover`` / ``cum_volume`` are emitted as causal cumulative snapshots.
"""
from __future__ import annotations

import math
from datetime import timedelta

from core.models import ExecutionMode, MinuteBar, TickEvent
from core.rules import get_krx_tick_size

DEFAULT_MAX_TICKS_PER_BAR = 64


def _snap(price: float) -> float:
    if price <= 0.0:
        return float(price)
    tick = get_krx_tick_size(price)
    return float(round(price / tick) * tick)


def _leg_tick_count(p_from: float, p_to: float) -> int:
    """Number of KRX tick steps between two prices."""
    if p_from == p_to:
        return 0
    lo, hi = min(p_from, p_to), max(p_from, p_to)
    steps = 0
    cur = lo
    while cur < hi - 1e-9 and steps < 4096:
        cur += get_krx_tick_size(cur)
        steps += 1
    return steps


def _walk_leg(p_from: float, p_to: float, budget: int) -> list[float]:
    """Endpoint-inclusive walk from p_from to p_to, at most ``budget`` points."""
    if budget <= 0:
        return []
    steps = _leg_tick_count(p_from, p_to)
    if steps == 0:
        return [float(p_to)]
    n = min(steps, budget)
    out: list[float] = []
    for i in range(1, n + 1):
        out.append(float(p_to) if i == n and n == steps else _snap(p_from + (p_to - p_from) * (i / n)))
    return out


def _dedup_path(points: list[float]) -> list[float]:
    out: list[float] = []
    for p in points:
        if not out or p != out[-1]:
            out.append(p)
    return out


def tick_price_path(bar: MinuteBar, execution_mode: ExecutionMode, max_ticks_per_bar: int) -> list[float]:
    """Synthetic tick prices for one bar in causal visit order (open first).

    ``max_ticks_per_bar`` is the total number of emitted price points,
    including the opening point and the final close point.
    """
    anchors = [bar.open, bar.high, bar.low, bar.close] if execution_mode == "optimistic" else [bar.open, bar.low, bar.high, bar.close]
    budget = max(1, int(max_ticks_per_bar))
    path: list[float] = [float(bar.open)]
    for a, b in zip(anchors, anchors[1:], strict=False):
        remaining = budget - len(path)
        if remaining <= 0:
            break
        leg = _walk_leg(float(a), float(b), remaining)
        if leg and path and leg[0] == path[-1]:
            leg = leg[1:]
        path.extend(leg)
    path = _dedup_path(path)[:budget]
    if path[-1] != float(bar.close):
        if len(path) < budget:
            path.append(float(bar.close))
        else:
            path[-1] = float(bar.close)
        path = _dedup_path(path)
    return path



def _split_total(total: float, weights: list[float]) -> list[float]:
    """Proportional split of ``total`` with exact-sum correction on the last part."""
    n = len(weights)
    if n == 0:
        return []
    wsum = sum(weights)
    if wsum <= 0.0:
        base = [total / n] * n
    else:
        base = [total * (w / wsum) for w in weights]
    base[-1] += total - sum(base)
    return base


def _leg_indices(prices: list[float], anchors: list[float]) -> list[int]:
    """Leg index per tick (0=open anchor leg); transitions at leg endpoints."""
    leg_of = [0] * len(prices)
    leg = 0
    for i in range(1, len(prices)):
        if leg < len(anchors) - 2 and prices[i] == float(anchors[leg + 1]):
            leg += 1
        leg_of[i] = leg
    return leg_of


def synthesize_ticks(
    bar: MinuteBar,
    *,
    execution_mode: ExecutionMode = "pessimistic",
    max_ticks_per_bar: int = DEFAULT_MAX_TICKS_PER_BAR,
    cum_turnover_before: float = 0.0,
    cum_volume_before: int = 0,
    day_open: float = 0.0,
    regular_day_low_before: float = 0.0,
    bar_vwap: float = 0.0,
) -> list[TickEvent]:
    """Expand one minute bar into causal synthetic ticks at KRX tick granularity."""
    prices = tick_price_path(bar, execution_mode, max_ticks_per_bar)
    n = len(prices)
    if n == 0:
        return []

    anchors = [bar.open, bar.high, bar.low, bar.close] if execution_mode == "optimistic" else [bar.open, bar.low, bar.high, bar.close]
    leg_weights = [abs(float(b) - float(a)) for a, b in zip(anchors, anchors[1:], strict=False)]
    leg_of = _leg_indices(prices, anchors)
    n_legs = max(1, len(leg_weights))
    leg_counts = [max(1, leg_of.count(li)) for li in range(n_legs)]
    tick_weights = [
        leg_weights[min(leg_of[i], n_legs - 1)] / leg_counts[min(leg_of[i], n_legs - 1)] if leg_weights else 1.0
        for i in range(n)
    ]

    bar_to = float(bar.turnover) if bar.turnover > 0 else float(bar.volume) * float(bar.close)
    vols = _split_total(float(bar.volume), tick_weights)
    tos = _split_total(bar_to, tick_weights)
    ivols = [int(math.floor(v)) for v in vols]
    ivols[-1] += int(bar.volume) - sum(ivols)
    ivols[-1] = max(ivols[-1], 0)
    tos[-1] += bar_to - sum(tos)

    eff_day_open = float(day_open) if day_open > 0 else float(bar.open)
    eff_vwap = float(bar_vwap) if bar_vwap > 0 else (float(bar.vwap) if bar.vwap > 0 else float(bar.close))
    run_low = float(regular_day_low_before) if regular_day_low_before > 0 else prices[0]
    cum_to = float(cum_turnover_before)
    cum_vol = int(cum_volume_before)
    out: list[TickEvent] = []
    for i, px in enumerate(prices):
        run_low = min(run_low, px)
        cum_to += tos[i]
        cum_vol += ivols[i]
        offset = timedelta(seconds=(59.0 * i / max(1, n - 1)) if n > 1 else 0.0)
        out.append(
            TickEvent(
                symbol=bar.symbol,
                dt=bar.dt + offset,
                price=float(px),
                volume=max(0, ivols[i]),
                turnover=max(0.0, tos[i]),
                cum_turnover=max(0.0, cum_to),
                cum_volume=max(0, cum_vol),
                day_open=eff_day_open,
                regular_day_open=eff_day_open,
                raw_day_open=eff_day_open,
                regular_day_low=float(run_low),
                raw_day_low=float(run_low),
                vwap=eff_vwap,
                venue_metadata={"synthetic_tick": True, "source_bar_dt": bar.dt.isoformat()},
            )
        )
    return out
