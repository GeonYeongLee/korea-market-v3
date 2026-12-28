"""
Extended Ports for Korea Market v4 (Screener & Overnight Position Ledger).
Separated from `engine/interfaces.py` to keep each module <= 300 lines and re-exported there.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime

from engine.market_models import ScreenerCandidate
from engine.order_models import Position


class IScreenerPort(ABC):
    """Cross-sectional universe screener for point-in-time ranking (e.g., 15:20 close)."""

    @abstractmethod
    async def scan_universe(
        self,
        as_of: datetime,
        max_candidates: int = 30,
        extra_symbols: set[str] | None = None,
    ) -> list[ScreenerCandidate]:
        """Returns causal point-in-time candidates strictly using data < `as_of`."""

    async def get_krx_open_price(self, symbol: str, as_of: datetime) -> float | None:
        """
        Returns the KRX regular-session open price for `symbol` as of `as_of`, or None.

        NXT (`H0UNCNT0`) ticks never carry `krx_day_open`, so the overnight
        KRX-open gap decision uses `"J"` quote `stck_oprc` in live mode and the
        first causal regular-session bar open in backtest mode.
        """
        _ = (symbol, as_of)
        return None


class IPositionStore(ABC):
    """Durable overnight position ownership store surviving restarts across days."""

    @abstractmethod
    def load(self) -> dict[str, Position]:
        """Loads persisted positions keyed by `strategy_id:symbol` (or symbol)."""

    @abstractmethod
    def save(self, positions: dict[str, Position]) -> None:
        """Atomically persists full position ledger to durable storage."""

    @abstractmethod
    def upsert(self, position: Position) -> None:
        """Inserts or updates a single held position."""

    @abstractmethod
    def remove(self, symbol: str, strategy_id: str = "") -> None:
        """Removes a closed position from durable storage."""

    @abstractmethod
    def reconcile_with_broker_positions(
        self, broker_positions: dict[str, Position]
    ) -> dict[str, Position]:
        """Reconciles authoritative broker holdings with persisted strategy metadata & entry_dt."""
