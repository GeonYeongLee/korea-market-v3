"""Aware Live KST Wall-Clock Adapter (`v4/adapters/kis/kr_spot/clock.py`)."""
from __future__ import annotations

import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

from v4.core.ports import IClock

KST = ZoneInfo("Asia/Seoul")


class KisLiveClock(IClock):
    """Wall-clock Asia/Seoul (aware) implementation of `IClock`."""

    def now(self) -> datetime:
        return datetime.now(KST)

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(max(0.0, float(seconds)))
