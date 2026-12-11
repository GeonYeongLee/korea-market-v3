"""Pure Clock Abstraction Port."""
from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date, datetime, time


class IClock(ABC):
    """Unified simulation and wall-clock port."""

    @abstractmethod
    def now(self) -> datetime: ...

    def today(self) -> date:
        return self.now().date()

    def time(self) -> time:
        return self.now().time()

    @abstractmethod
    def sync_time(self, dt: datetime) -> None: ...

    @abstractmethod
    async def sleep(self, seconds: float) -> None: ...
