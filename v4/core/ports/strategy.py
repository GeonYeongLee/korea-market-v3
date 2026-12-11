"""Pure Strategy Component, Blueprint, Spot, and Futures Strategy Contracts."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date, datetime, time
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from v4.core.models.market import (
    ConditionCandidate,
    ExecutionMode,
    IntradaySnapshot,
    MinuteBar,
    ScreenerCandidate,
    SymbolFeatures,
    TickEvent,
)
from v4.core.models.order import (
    EntryIntent,
    EntrySignal,
    ExitSignal,
    FuturesAction,
    FuturesContext,
    OrderEvent,
    VectorizedSignalBatch,
)
from v4.core.models.portfolio import Position
from v4.core.rules.base import IMarketRules


class DiscoveryMode(str, Enum):
    CONDITION_SEARCH = "condition_search"
    SCREENER = "screener"
    WATCHLIST = "watchlist"


class IScannerComponent(ABC):
    name: str = "base_scanner"
    execution_mode: ExecutionMode = "pessimistic"
    start_time: time = time(9, 1)
    end_time: time = time(9, 15)

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        self.execution_mode = mode

    @abstractmethod
    def on_day_open(
        self,
        current_date: date,
        prev_closes: Optional[Dict[str, float]] = None,
        features: Optional[Dict[str, SymbolFeatures]] = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: Optional[ExecutionMode] = None,
    ) -> None: ...

    @abstractmethod
    def on_bar(self, current_date: date, bar: MinuteBar) -> Optional[List[str]]: ...

    @abstractmethod
    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: Optional[IntradaySnapshot] = None,
        recent_bars: Optional[List[MinuteBar]] = None,
    ) -> bool: ...

    def select_from_screener(
        self, candidates: List[ScreenerCandidate]
    ) -> List[ScreenerCandidate]:
        return []

    def is_disqualified(self, symbol: str) -> bool:
        return False

    def get_reject_reason(self, symbol: str) -> str:
        return ""

    def get_day_open(self, symbol: str) -> Optional[float]:
        return None

    def get_prev_close(self, symbol: str) -> Optional[float]:
        return None

    def register_day_open(
        self, symbol: str, day_open: float, regular_day_low: float = 0.0, prev_close: float = 0.0
    ) -> None:
        return None

    def effective_min_turnover(self, symbol: str) -> float:
        return float(getattr(self, "min_cum_turnover", 0.0))

    def check_live_tick_mae(self, symbol: str, day_open: float, regular_day_low: float) -> bool:
        return False


class IEntryComponent(ABC):
    name: str = "base_entry"
    start_time: time = time(9, 1)
    end_time: time = time(9, 15)
    target_notional: float = 10_000_000.0

    @abstractmethod
    def on_day_open(
        self,
        current_date: date,
        features: Optional[Dict[str, SymbolFeatures]] = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None: ...

    @abstractmethod
    def evaluate_entry(
        self,
        symbol: str,
        bar: Optional[MinuteBar] = None,
        tick: Optional[TickEvent] = None,
        context_state: Optional[Dict[str, Any]] = None,
    ) -> Optional[EntrySignal]: ...

    def evaluate_screener_entry(
        self, cand: ScreenerCandidate, dt: datetime, *, slot_notional: Optional[float] = None
    ) -> Optional[EntrySignal]:
        return None

    def resolve_slot_notional(
        self, selected_count: int, effective_capital: float, default_slot_notional: float
    ) -> float:
        return default_slot_notional

    def register_day_open(self, symbol: str, price: float) -> None:
        return None

    def rollback_entered_symbol(self, symbol: str) -> None:
        return None


class IExitComponent(ABC):
    name: str = "base_exit"
    execution_mode: ExecutionMode = "pessimistic"
    hard_timeout: Optional[time] = time(15, 21)

    @property
    def ambiguity_mode(self) -> ExecutionMode:
        return self.execution_mode

    @ambiguity_mode.setter
    def ambiguity_mode(self, value: ExecutionMode) -> None:
        self.execution_mode = value

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        self.execution_mode = mode

    @abstractmethod
    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: Optional[ExecutionMode] = None,
    ) -> None: ...

    @abstractmethod
    def on_position_opened(self, position: Position) -> None: ...

    def elevate_to_phase2(self, position: Position, ref_bar: Optional[MinuteBar] = None) -> None:
        return None

    @abstractmethod
    def evaluate_exit(
        self,
        position: Position,
        bar: Optional[MinuteBar] = None,
        tick: Optional[TickEvent] = None,
    ) -> Optional[ExitSignal]: ...

    def compute_target_price(self, position: Position) -> Optional[float]:
        return None

    def apply_fill_targets(self, position: Position) -> None:
        if position.stop_loss_price <= 0.0:
            self.on_position_opened(position)

    def planned_live_exit_actions(
        self, positions: Dict[str, Position], dt: datetime
    ) -> List[Tuple[ExitSignal, bool]]:
        return []

    def rollback_live_exit(self, symbol: str, *, is_krx_open: bool = False) -> None:
        return None


@dataclass(frozen=True, slots=True)
class SpotStrategyBlueprint:
    """Declarative Lego-block strategy specification assembled by Spot engine."""

    strategy_id: str
    name: str
    discovery_mode: DiscoveryMode
    scanner: IScannerComponent
    entry: IEntryComponent
    exit_policy: IExitComponent
    market_rules: IMarketRules
    total_capital: float = 10_000_000.0
    max_daily_positions: int = 2
    base_slots: int = 2
    dynamic_slots: bool = True
    execution_mode: ExecutionMode = "pessimistic"
    allow_overnight: bool = False
    enable_premarket: bool = False
    metadata: Dict[str, Any] = field(default_factory=dict)


class ISpotStrategy(ABC):
    """Canonical spot strategy interface consumed by `SpotTradingRunner` & `audit/`."""

    strategy_id: str
    name: str
    allow_overnight: bool
    enable_premarket: bool
    discovery_mode: DiscoveryMode
    market_rules: IMarketRules
    scanner: IScannerComponent
    entry: IEntryComponent
    exit_policy: IExitComponent

    @property
    @abstractmethod
    def cutoff_time(self) -> time: ...

    @abstractmethod
    def should_continue_day(self, t: time) -> bool: ...

    @abstractmethod
    def reset_for_audit(self) -> None: ...

    @abstractmethod
    def apply_fill_targets(self, ev: OrderEvent, pos: Optional[Position]) -> None: ...


class IFuturesFeatureTracker(ABC):
    """Causal per-bar feature tracker injected into futures runner & live strategies."""

    @abstractmethod
    def update(self, bar: MinuteBar) -> Any: ...

    def reset(self) -> None:
        return None


class IFuturesSizer(ABC):
    """Contracts allocator converting an EntryIntent & risk budget into discrete leg quantities."""

    @abstractmethod
    def allocate(
        self, intent: EntryIntent, equity: float, specs: Dict[str, Any]
    ) -> Dict[str, int]: ...


class IFuturesStrategy(ABC):
    """Pluggable futures strategy contract (decoupled from brokerage & execution loop)."""

    name: str = "base_futures_strategy"
    warmup_bars: int = 200

    @abstractmethod
    def create_tracker(self) -> IFuturesFeatureTracker: ...

    @abstractmethod
    def on_bar_flat(
        self, bar: MinuteBar, snapshot: Any, ctx: FuturesContext
    ) -> Optional[EntryIntent]: ...

    @abstractmethod
    def on_bar_position(
        self, bar: MinuteBar, snapshot: Any, position: Any, ctx: FuturesContext
    ) -> FuturesAction: ...

    def export_state(self) -> Dict[str, Any]:
        return {}

    def load_state(self, state: Dict[str, Any]) -> None:
        return None

    def reset_session(self) -> None:
        return None


class IVectorizedFuturesStrategy(ABC):
    """Optional fast batch evaluation protocol sharing causality with `IFuturesStrategy`."""

    @abstractmethod
    def prepare_features(self, df: Any) -> Any: ...

    @abstractmethod
    def evaluate_vectorized(self, feat_df: Any) -> VectorizedSignalBatch: ...
