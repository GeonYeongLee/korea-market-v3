"""Vendor-Neutral Core Market & Event Models."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time
from typing import Any, Dict, Literal, Optional, Union

ExecutionMode = Literal["pessimistic", "optimistic"]


@dataclass(frozen=True, slots=True)
class SessionSchedule:
    """Trading session schedule supporting regular, extended, and overnight midnight-crossing sessions."""

    trade_date: date
    market_open_time: time = time(9, 0)
    market_close_time: time = time(15, 30)
    premarket_open_time: Optional[time] = field(default=None, compare=False)
    auction_close_start: time = field(default=time(15, 20), compare=False)
    timezone: str = field(default="Asia/Seoul", compare=False)
    crosses_midnight: bool = field(default=False, compare=False)

    def bars_per_session(self) -> int:
        open_m = self.market_open_time.hour * 60 + self.market_open_time.minute
        close_m = self.market_close_time.hour * 60 + self.market_close_time.minute
        if self.crosses_midnight or close_m <= open_m:
            close_m += 1440
        return close_m - open_m


@dataclass(frozen=True, slots=True)
class SymbolFeatures:
    """Strictly causal (t-1 settled) symbol features with neutral venue metadata."""

    symbol: str
    prior_atr20_pct: float
    prior_adto20: float
    prev_close: float = 0.0
    prev_60d_high: float = 0.0
    venue_metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class ScreenerCandidate:
    """Point-in-time cross-sectional universe screener candidate strictly < as_of."""

    symbol: str
    name: str = ""
    as_of: Optional[datetime] = None
    turnover: float = 0.0
    turnover_rank: int = 0
    day_open: float = 0.0
    day_high: float = 0.0
    day_low: float = 0.0
    current_price: float = 0.0
    prev_close: float = 0.0
    change_pct: float = 0.0
    body_ret: float = 0.0
    upper_shadow: float = 0.0
    lower_shadow: float = 0.0
    prev_60d_high: float = 0.0
    ratio_60d: float = 1.0
    tier: int = 1
    score: float = 0.0
    venue_metadata: Dict[str, Any] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class MinuteBar:
    """Standardized 1-minute OHLCV bar."""

    symbol: str
    dt: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    turnover: float = 0.0
    vwap: float = 0.0
    cum_turnover: float = 0.0
    is_premarket: bool = False
    source: str = ""

    @property
    def time(self) -> time:
        return self.dt.time()

    @property
    def date(self) -> date:
        return self.dt.date()


@dataclass(slots=True)
class ConditionCandidate:
    """Vendor-neutral condition/scanner candidate snapshot."""

    symbol: str
    name: str = ""
    day_open: float = 0.0
    regular_day_low: float = 0.0
    prior_regular_day_low: float = 0.0
    regular_cum_turnover: float = 0.0
    current_price: float = 0.0
    prev_close: float = 0.0
    bar_open: float = 0.0
    bar_high: float = 0.0
    bar_low: float = 0.0
    bar_close: float = 0.0
    bar_volume: int = 0
    bar_turnover: float = 0.0
    bar_dt: Optional[datetime] = None
    curr_bar_surge_ok: Optional[bool] = None
    prev_bar_surge_ok: Optional[bool] = None
    seq: str = ""
    as_of: Optional[datetime] = None
    chgrate: float = 0.0
    cttr: float = 0.0
    venue_metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class IntradaySnapshot:
    """Causal intraday snapshot strictly as of `as_of`."""

    symbol: str
    as_of: datetime
    day_open: float
    day_low: float
    day_high: float
    current_price: float
    cum_turnover: float
    cum_volume: int
    source: str = ""
    prev_close: float = 0.0
    premarket_low: float = 0.0
    premarket_turnover: float = 0.0
    venue_metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class MinutePulseEvent:
    """Time-based pulse event driving scheduled checks and bar boundaries."""

    dt: datetime
    is_minute_boundary: bool = True
    is_session_end: bool = False

    @property
    def time(self) -> time:
        return self.dt.time()

    @property
    def date(self) -> date:
        return self.dt.date()


@dataclass(slots=True)
class TickEvent:
    """Broker-neutral real-time tick event (`day_low` isolated from premarket contamination)."""

    symbol: str
    dt: datetime
    price: float
    volume: int
    turnover: float = 0.0
    cum_turnover: float = 0.0
    cum_volume: int = 0
    bid: float = 0.0
    ask: float = 0.0
    day_open: float = 0.0
    regular_day_open: float = 0.0
    raw_day_open: float = 0.0
    regular_day_low: float = 0.0
    raw_day_low: float = 0.0
    vwap: float = 0.0
    volume_power: float = 0.0
    venue_metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.day_open <= 0.0 and self.regular_day_open > 0.0:
            self.day_open = self.regular_day_open

    @property
    def day_low(self) -> float:
        return self.regular_day_low

    @property
    def time(self) -> time:
        return self.dt.time()

    @property
    def date(self) -> date:
        return self.dt.date()


@dataclass(slots=True)
class BarCloseEvent:
    """Completed 1-minute bar event with standard `is_backfill` flag."""

    symbol: str
    dt: datetime
    bar: MinuteBar
    is_backfill: bool = False

    @property
    def time(self) -> time:
        return self.dt.time()

    @property
    def date(self) -> date:
        return self.dt.date()


MarketEvent = Union[MinutePulseEvent, TickEvent, BarCloseEvent]
