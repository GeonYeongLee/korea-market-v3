"""
Adaptive Turnover-Deficit Cooldown Decorator for `IConditionSearchPort`.
Structurally reduces redundant KIS REST snapshot (`UN`+`J`) and minute-bar calls
on low-turnover or intra-minute repeated candidates without touching strategy or gate logic.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Any

from v4.interfaces import IConditionSearchPort
from v4.models import ConditionCandidate, IntradaySnapshot, MinuteBar


@dataclass(frozen=True)
class TurnoverDeficitCooldownPolicy:
    """
    Continuous monotonic cooldown curve driven by turnover deficit `(1 - cum_to / eff_min_to)`.
    Closer candidates near threshold poll at full speed; far-below-threshold symbols back off smoothly.
    """

    max_snapshot_cooldown_sec: float = 20.0
    min_snapshot_cooldown_sec: float = 0.0
    curve_exponent: float = 2.0
    minute_bars_cooldown_sec: float = 3.0

    def __post_init__(self) -> None:
        max_cd = max(0.0, float(self.max_snapshot_cooldown_sec))
        min_cd = min(max_cd, max(0.0, float(self.min_snapshot_cooldown_sec)))
        exp = max(0.1, float(self.curve_exponent))
        bars_cd = max(0.0, float(self.minute_bars_cooldown_sec))
        object.__setattr__(self, "max_snapshot_cooldown_sec", max_cd)
        object.__setattr__(self, "min_snapshot_cooldown_sec", min_cd)
        object.__setattr__(self, "curve_exponent", exp)
        object.__setattr__(self, "minute_bars_cooldown_sec", bars_cd)

    def snapshot_cooldown_sec(self, cum_turnover: float, eff_min_turnover: float) -> float:
        """Returns continuous snapshot cache TTL in seconds; 0.0 when threshold is met or invalid."""
        if not math.isfinite(eff_min_turnover) or eff_min_turnover <= 0.0:
            return 0.0
        ratio = cum_turnover / eff_min_turnover if math.isfinite(cum_turnover) else 0.0
        clamped_ratio = min(1.0, max(0.0, ratio))
        deficit = 1.0 - clamped_ratio
        if deficit <= 0.0:
            return 0.0
        span = self.max_snapshot_cooldown_sec - self.min_snapshot_cooldown_sec
        return self.min_snapshot_cooldown_sec + span * (deficit**self.curve_exponent)


@dataclass(frozen=True)
class _SnapshotCacheEntry:
    snapshot: IntradaySnapshot
    fetched_at: datetime


@dataclass(frozen=True)
class _BarsCacheEntry:
    bars: tuple[MinuteBar, ...]
    fetched_at: datetime
    bar_minute: datetime
    limit: int


class ThrottledConditionSearchAdapter(IConditionSearchPort):
    """
    Self-invalidating `IConditionSearchPort` decorator that throttles low-turnover snapshots
    proportionally to turnover deficit and caches intra-minute bar fetches across poll ticks.
    """

    def __init__(
        self,
        inner: IConditionSearchPort,
        min_turnover_fn: Callable[[str], float],
        policy: TurnoverDeficitCooldownPolicy | None = None,
    ) -> None:
        self._inner = inner
        self._min_turnover_fn = min_turnover_fn
        self.policy = policy or TurnoverDeficitCooldownPolicy()
        self._cache_date: date | None = None
        self._latest_krx_turnover: dict[str, float] = {}
        self._snapshot_cache: dict[str, _SnapshotCacheEntry] = {}
        self._bars_cache: dict[str, _BarsCacheEntry] = {}
        self.snapshot_cache_hits: int = 0
        self.bars_cache_hits: int = 0

    @property
    def rest_call_count(self) -> int:
        return int(getattr(self._inner, "rest_call_count", 0))

    @property
    def limiter(self) -> Any:
        return getattr(self._inner, "limiter", None)

    def compute_min_cycle_sec(self, calls_in_cycle: int = 1) -> float:
        fn = getattr(self._inner, "compute_min_cycle_sec", None)
        return float(fn(calls_in_cycle)) if callable(fn) else 1.0

    def set_market_open_time(self, market_open_time: time) -> None:
        fn = getattr(self._inner, "set_market_open_time", None)
        if callable(fn):
            fn(market_open_time)

    def clear_cache(self) -> None:
        self._latest_krx_turnover.clear()
        self._snapshot_cache.clear()
        self._bars_cache.clear()

    def _sync_date(self, as_of: datetime) -> None:
        d = as_of.date()
        if self._cache_date != d:
            self.clear_cache()
            self._cache_date = d

    async def poll_candidates(self, as_of: datetime, seq: str = "0") -> list[ConditionCandidate]:
        self._sync_date(as_of)
        candidates = await self._inner.poll_candidates(as_of, seq=seq)
        for cand in candidates:
            if math.isfinite(cand.krx_cum_turnover) and cand.krx_cum_turnover > 0.0:
                self._latest_krx_turnover[cand.symbol] = float(cand.krx_cum_turnover)
        return candidates

    async def get_intraday_snapshot(self, symbol: str, as_of: datetime) -> IntradaySnapshot | None:
        self._sync_date(as_of)
        eff_min_to = float(self._min_turnover_fn(symbol))
        entry = self._snapshot_cache.get(symbol)
        if entry is not None:
            effective_to = max(
                entry.snapshot.cum_turnover, self._latest_krx_turnover.get(symbol, 0.0)
            )
            cooldown = self.policy.snapshot_cooldown_sec(effective_to, eff_min_to)
            elapsed = (as_of - entry.fetched_at).total_seconds()
            if 0.0 <= elapsed < cooldown:
                self.snapshot_cache_hits += 1
                return entry.snapshot

        snap = await self._inner.get_intraday_snapshot(symbol, as_of)
        is_complete = (
            snap is not None
            and snap.day_open > 0.0
            and snap.day_low > 0.0
            and snap.prev_close > 0.0
        )
        if is_complete and snap is not None:
            cooldown = self.policy.snapshot_cooldown_sec(snap.cum_turnover, eff_min_to)
            if cooldown > 0.0:
                self._snapshot_cache[symbol] = _SnapshotCacheEntry(snapshot=snap, fetched_at=as_of)
            else:
                self._snapshot_cache.pop(symbol, None)
        else:
            self._snapshot_cache.pop(symbol, None)
        return snap

    async def get_recent_minute_bars(
        self, symbol: str, as_of: datetime, limit: int = 30
    ) -> list[MinuteBar]:
        self._sync_date(as_of)
        curr_min = as_of.replace(second=0, microsecond=0)
        entry = self._bars_cache.get(symbol)
        bars_cd = self.policy.minute_bars_cooldown_sec
        if (
            entry is not None
            and bars_cd > 0.0
            and entry.bar_minute == curr_min
            and entry.limit >= limit
        ):
            elapsed = (as_of - entry.fetched_at).total_seconds()
            if 0.0 <= elapsed < bars_cd:
                self.bars_cache_hits += 1
                return list(entry.bars)

        bars = await self._inner.get_recent_minute_bars(symbol, as_of, limit=limit)
        if bars and bars_cd > 0.0:
            self._bars_cache[symbol] = _BarsCacheEntry(
                bars=tuple(bars),
                fetched_at=as_of,
                bar_minute=curr_min,
                limit=int(limit),
            )
        else:
            self._bars_cache.pop(symbol, None)
        return bars
