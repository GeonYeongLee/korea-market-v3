"""Kiwoom realtime feed placeholder (Phase 4)."""
from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from datetime import date
from typing import Any

from v4.core.models import MarketEvent, MinuteBar
from v4.core.ports.feed import IRealtimeFeedPort
from v4.core.registry import FeedRegistry


class KiwoomFeedAdapter(IRealtimeFeedPort):
    def __init__(self, profile: Any = None) -> None:
        self._started = False
        self._subscribed: list[str] = []

    async def start(self) -> None:
        self._started = True

    async def stop(self) -> None:
        self._started = False
        self._subscribed.clear()

    def request_stop(self) -> None:
        self._started = False

    async def subscribe(self, symbol: str, venue_hint: Mapping[str, Any] | None = None) -> bool:
        if symbol not in self._subscribed:
            self._subscribed.append(symbol)
        return True

    async def unsubscribe(self, symbol: str) -> None:
        self._subscribed = [s for s in self._subscribed if s != symbol]

    def active_symbols(self) -> list[str]:
        return list(self._subscribed)

    async def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        return
        yield  # pragma: no cover

    async def fetch_history(
        self, symbol: str, lookback_bars: int, bar_interval: str = "1m", as_of: date | None = None
    ) -> list[MinuteBar]:
        raise NotImplementedError("Kiwoom feed not wired")


FeedRegistry.register("kiwoom_kr_spot", KiwoomFeedAdapter)
FeedRegistry.register("kiwoom_kr_futures", KiwoomFeedAdapter)
