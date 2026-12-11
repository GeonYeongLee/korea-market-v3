"""Pure Top-Level Trading Engine Plugin Contract."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from v4.core.models.portfolio import AccountBalance, Position, TradeRecord


class MarketKind(str, Enum):
    SPOT = "SPOT"
    FUTURES = "FUTURES"


@dataclass(frozen=True, slots=True)
class EngineDescriptor:
    plugin_id: str
    market_kind: MarketKind
    market_region: str
    asset_class: str
    broker_name: str
    is_simulated: bool
    symbols: Tuple[str, ...] = ()
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class EngineRunSummary:
    plugin_id: str
    market_kind: MarketKind
    trades: List[TradeRecord]
    total_net_pnl: float
    trade_count: int
    open_positions: Dict[str, Position]
    metadata: Dict[str, Any] = field(default_factory=dict)


class ITradingEnginePlugin(ABC):
    """Unified lifecycle contract shared across Spot and Futures engine plugins."""

    @property
    @abstractmethod
    def descriptor(self) -> EngineDescriptor: ...

    @abstractmethod
    async def run(
        self,
        *,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> EngineRunSummary: ...

    @abstractmethod
    def request_stop(self) -> None: ...

    @abstractmethod
    def get_positions(self) -> Dict[str, Position]: ...

    @abstractmethod
    def get_completed_trades(self) -> List[TradeRecord]: ...

    @abstractmethod
    def get_balance(self) -> AccountBalance: ...

    @abstractmethod
    async def emergency_stop(self, reason: str) -> None: ...
