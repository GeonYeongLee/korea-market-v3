"""Deterministic Aware Simulation Clock (`v4/adapters/sim/spot/clock.py`)."""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from v4.adapters.sim.spot._dates import KST, ensure_kst
from v4.core.ports import IClock


class SimClock(IClock):
    """Virtual simulation clock advanced deterministically without wall-clock sleeps."""

    def __init__(self, initial_dt: Optional[datetime] = None) -> None:
        self._now: datetime = ensure_kst(initial_dt) if initial_dt is not None else datetime(2026, 1, 2, 9, 0, 0, tzinfo=KST)

    def now(self) -> datetime:
        return self._now

    def sync_time(self, dt: datetime) -> None:
        self._now = dt if dt.tzinfo is not None else dt.replace(tzinfo=self._now.tzinfo or KST)

    async def sleep(self, seconds: float) -> None:
        return None


BacktestClock = SimClock
