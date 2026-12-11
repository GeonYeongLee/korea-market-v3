"""Wall clock for the Sim futures broker."""
from __future__ import annotations

from datetime import datetime

from v4.core.ports import IClock


class SimWallClock(IClock):
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        import asyncio

        await asyncio.sleep(seconds)
