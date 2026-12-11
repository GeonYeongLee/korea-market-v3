"""Pure Persistence Port Contracts (Concrete Implementations Live in Adapters)."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict

from v4.core.models.portfolio import Position


class IPositionStore(ABC):
    """Durable position ownership ledger contract."""

    @abstractmethod
    def load(self) -> Dict[str, Position]: ...

    @abstractmethod
    def save(self, positions: Dict[str, Position]) -> None: ...

    @abstractmethod
    def upsert(self, position: Position) -> None: ...

    @abstractmethod
    def remove(self, symbol: str, strategy_id: str = "") -> None: ...

    @abstractmethod
    def reconcile_with_broker_positions(
        self, broker_positions: Dict[str, Position]
    ) -> Dict[str, Position]: ...


class IDailyStateStore(ABC):
    """Durable per-account daily state and risk counter store contract."""

    @abstractmethod
    def load_state(self) -> Dict[str, Any]: ...

    @abstractmethod
    def save_state(self, state: Dict[str, Any]) -> None: ...
