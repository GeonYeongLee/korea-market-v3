"""Pure Market-Data, Realtime Feed, Condition Search, Screener, and Rollover Ports."""
from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import date, datetime
from typing import Any, AsyncIterator, Dict, List, Mapping, Optional, Sequence, Union

from v4.core.models.market import (
    ConditionCandidate,
    IntradaySnapshot,
    MarketEvent,
    MinuteBar,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
)


class IMarketDataPort(ABC):
    """Session schedules, causal t-1 symbol features, and prior closes."""

    @abstractmethod
    async def get_session_schedule(self, d: date) -> SessionSchedule: ...

    @abstractmethod
    async def get_symbol_features(self, d: date) -> Dict[str, SymbolFeatures]: ...

    @abstractmethod
    async def get_prev_closes(self, d: date) -> Dict[str, float]: ...


class IScreenerPort(ABC):
    """Cross-sectional universe screener returning candidates strictly < `as_of`."""

    @abstractmethod
    async def scan_universe(
        self, as_of: datetime, max_candidates: int = 30
    ) -> List[ScreenerCandidate]: ...


class IConditionSearchPort(ABC):
    """Condition search and causal point-in-time snapshot port with pacing hooks."""

    @property
    def rest_call_count(self) -> int:
        return 0

    def compute_min_cycle_sec(self, calls_in_cycle: int) -> float:
        return 0.0

    @abstractmethod
    async def poll_candidates(
        self, as_of: datetime, seq: str = "0"
    ) -> List[ConditionCandidate]: ...

    @abstractmethod
    async def get_intraday_snapshot(
        self, symbol: str, as_of: datetime
    ) -> Optional[IntradaySnapshot]: ...

    @abstractmethod
    async def get_recent_minute_bars(
        self, symbol: str, as_of: datetime, limit: int = 30
    ) -> List[MinuteBar]: ...


class IRealtimeFeedPort(ABC):
    """Vendor-neutral real-time & replay market event feed."""

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def stop(self) -> None: ...

    def request_stop(self) -> None:
        return None

    @abstractmethod
    async def subscribe(
        self, symbol: str, venue_hint: Optional[Mapping[str, Any]] = None
    ) -> bool: ...

    async def subscribe_many(
        self,
        symbols: Sequence[str],
        venue_hints: Optional[Mapping[str, Mapping[str, Any]]] = None,
    ) -> Dict[str, bool]:
        results: Dict[str, bool] = {}
        hints = venue_hints or {}
        for sym in symbols:
            results[sym] = await self.subscribe(sym, venue_hint=hints.get(sym))
        return results

    @abstractmethod
    async def unsubscribe(self, symbol: str) -> None: ...

    @abstractmethod
    def active_symbols(self) -> List[str]: ...

    @abstractmethod
    def stream_events(
        self, start_date: Optional[date] = None, end_date: Optional[date] = None
    ) -> AsyncIterator[MarketEvent]: ...

    async def fetch_history(
        self,
        symbol: str,
        lookback_bars: int,
        bar_interval: str = "1m",
        as_of: Optional[Union[date, datetime]] = None,
    ) -> List[MinuteBar]:
        raise NotImplementedError("Historical bar fetch is not supported by this feed")


class IContractRollableFeed(IRealtimeFeedPort):
    """Extended feed contract supporting multi-root contract pinning & rollover re-warming."""

    @abstractmethod
    def pin_contract(self, symbol_root: str, contract_month: str) -> None: ...

    @abstractmethod
    def unpin_contract(self, symbol_root: str) -> None: ...

    @abstractmethod
    async def refresh_contract_if_rolled(
        self, as_of: Optional[date] = None
    ) -> List[str]: ...

    def supports_rollover_rewarm(self) -> bool:
        return False
