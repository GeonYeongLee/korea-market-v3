"""
Pure Abstract Ports for CME Futures Live Execution & Feed Adapters (DIP).

`NqLiveTradingRunner` communicates strictly through `IFuturesFeedPort` and
`IFuturesBrokerPort`, keeping all broker/exchange protocol details (KIS REST TR_IDs,
IBKR `ib_insync` orders, or local Mock simulation) cleanly encapsulated inside adapters.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Sequence, Tuple

from v4.interfaces import IBrokerPort, IPositionStore, IRealtimeFeedPort
from v4.models import MinuteBar, OrderEvent, OrderRequest, Position
from v4.nq.models import FuturesContractSpec


@dataclass(frozen=True, slots=True)
class RemotePositionSummary:
    """Normalized remote open futures holdings grouped by symbol & direction."""

    query_ok: bool
    long_qty: Dict[str, int] = field(default_factory=dict)
    short_qty: Dict[str, int] = field(default_factory=dict)

    def qty_for_direction(self, symbol: str, direction: int) -> int:
        return self.long_qty.get(symbol, 0) if direction > 0 else self.short_qty.get(symbol, 0)

    def opposite_qty_for_direction(self, symbol: str, direction: int) -> int:
        return self.short_qty.get(symbol, 0) if direction > 0 else self.long_qty.get(symbol, 0)


class IFuturesFeedPort(IRealtimeFeedPort):
    """Canonical CME futures market-data feed port extending `IRealtimeFeedPort`."""

    contract_month: Optional[str] = None

    @abstractmethod
    async def fetch_warmup_bars(
        self, duration_str: str = "35 D", max_chunk_days: int = 2
    ) -> List[MinuteBar]:
        """Loads causal historical 1-minute bars to warm up indicators."""

    @abstractmethod
    async def refresh_contract_if_rolled(self, as_of: Optional[date] = None) -> bool:
        """Switches active contract month if CME quarterly rollover crossed; returns True if changed."""

    @abstractmethod
    def request_stop(self) -> None:
        """Signals any active streaming loop to exit cleanly."""

    def supports_rollover_rewarm(self) -> bool:
        """Returns True if historical re-warm on the newly rolled contract is supported."""
        return False


class IFuturesBrokerPort(IBrokerPort):
    """Canonical CME futures execution broker port extending `IBrokerPort`."""

    async def start(self) -> None:
        """Initializes broker session / connection if required."""
        return None

    async def stop(self) -> None:
        """Cleanly disconnects or flushes broker session resources."""
        return None

    @property
    @abstractmethod
    def is_simulated(self) -> bool:
        """True for local simulation (`MockFuturesBrokerAdapter` / `dry_run`), False for remote execution."""

    @property
    @abstractmethod
    def broker_name(self) -> str:
        """Human-readable adapter tag e.g. `MOCK`, `IBKR_PAPER`, `IBKR_LIVE`, `KIS_REAL`."""

    @property
    def last_reconcile_ok(self) -> bool:
        """Whether the most recent remote position reconciliation succeeded."""
        return True

    @property
    def last_sync_orders_ok(self) -> bool:
        """Whether the most recent remote open-order sync succeeded."""
        return True

    @property
    def realized_pnl(self) -> float:
        """Cumulative realized net PnL tracked by this broker instance."""
        return 0.0

    @abstractmethod
    def resolve_symbol(self, root: str, as_of: Optional[date] = None) -> Tuple[str, str]:
        """Resolves `(broker_symbol, YYYYMM)` for CME `NQ` / `MNQ`."""

    @abstractmethod
    def contract_spec(self, symbol: str) -> Tuple[float, float]:
        """Returns `(point_value_usd, commission_per_side_usd)` for `symbol`."""

    @abstractmethod
    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        """Submits an entry, protective STOP, LIMIT, or reduce-only exit order."""

    @abstractmethod
    async def cancel_order(self, order_id: str, symbol: str = "", qty: int = 1) -> bool:
        """Cancels an open futures order by order ID, symbol, and optional quantity."""

    @abstractmethod
    def reconcile_positions(
        self, position_store: Optional[IPositionStore] = None
    ) -> Dict[str, Position]:
        """Synchronizes local positions with authoritative broker holdings and optional durable store."""

    @abstractmethod
    def query_remote_positions(self) -> RemotePositionSummary:
        """Returns normalized directional quantities currently open at the remote broker."""

    @abstractmethod
    def is_order_still_open(self, order_id: str) -> Tuple[bool, bool]:
        """Checks `(query_ok, still_open)` for a specific resting order ID."""

    @abstractmethod
    def lookup_order_fill(self, order_id: str) -> Optional[Tuple[float, int]]:
        """Looks up `(vwap_fill_price, total_filled_qty)` for an order ID, or None if unavailable."""

    @abstractmethod
    def record_external_fill(
        self,
        order_id: str,
        req: OrderRequest,
        fill_px: float,
        dt: datetime,
        fill_qty: Optional[int] = None,
    ) -> OrderEvent:
        """Applies an externally detected fill (e.g. exchange STOP fill) into local ledger/cash."""

    async def settle_delay(self, seconds: float) -> None:
        """Brief async wait used for remote settlement confirmation (respects injected test clocks)."""
        return None

    @abstractmethod
    async def emergency_kill_switch(self, reason: str = "EMERGENCY_KILL_SWITCH") -> Dict[str, Any]:
        """Locks new entries, cancels all open orders safely, and flattens remaining positions."""

    def check_connectivity(self) -> Tuple[bool, str]:
        """Pre-flight connectivity/readiness check returning `(ok, details)`."""
        return True, f"{self.broker_name} ready"


class IFuturesStrategy(ABC):
    """Abstract strategy contract injected into `NqLiveTradingRunner` & `run_nq_backtest`."""

    name: str = "base_futures_strategy"

    @property
    @abstractmethod
    def engines(self) -> Sequence[Any]:
        """Ordered sequence of signal sub-engines evaluated per bar."""

    @abstractmethod
    def evaluate_bar(
        self,
        snap: Any,
        daily_counts: Dict[str, int],
        bars_since_exit: int,
        daily_pnl: float,
        has_open_position: bool,
    ) -> Optional[Any]:
        """Returns a strategy signal when flat and an entry triggers, else None."""

    def reset_session(self) -> None:
        """Optional session reset hook."""
        return None


class IFuturesFeatureTracker(ABC):
    """Abstract causal bar-by-bar feature tracker contract for futures strategies."""

    @abstractmethod
    def update(
        self,
        dt: datetime,
        open_: float,
        high: float,
        low: float,
        close: float,
        volume: float,
    ) -> Any:
        """Consumes one completed 1m bar causally and returns a feature snapshot."""
