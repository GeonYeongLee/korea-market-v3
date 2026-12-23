"""
Abstract Ports & Strategy Component Contracts for Korea Market v4 (DIP).
All strategy and unified runner code communicates solely through these interfaces.
Adapters (`v4/adapters/backtest/` and `v4/adapters/kis/`) implement the I/O ports.
Strategy components (`v4/strategy/`) remain strictly synchronous & audit-compatible.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Any, Protocol, runtime_checkable

from v4.models import (
    AccountBalance,
    ConditionCandidate,
    EntrySignal,
    ExecutionMode,
    ExitSignal,
    IntradaySnapshot,
    MarketEvent,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    Position,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
    TradeRecord,
)

ExecutionCallback = Callable[[OrderEvent], Awaitable[None] | None]


class IClock(ABC):
    """Unified simulation/wall-clock abstraction."""

    @abstractmethod
    def now(self) -> datetime:
        """Returns current simulated or live KST datetime."""

    def today(self) -> date:
        return self.now().date()

    def time(self) -> time:
        return self.now().time()

    @abstractmethod
    def sync_time(self, dt: datetime) -> None:
        """Advances virtual clock in backtest; no-op in live."""

    @abstractmethod
    async def sleep(self, seconds: float) -> None:
        """Awaits wall time in live; no-op in backtest."""


@dataclass(frozen=True, slots=True)
class OrderBookSnapshot:
    """Point-in-time order book at order submission (live-only telemetry).

    Backtest has no order book (1m OHLC only), so backtest adapters return
    None and callers log nothing. `asks`/`bids` hold up to 10 (price, qty)
    pairs per side, best first, so residual capacity usable for sizing
    (e.g. ask notional up to a limit price) can be computed live.
    """

    symbol: str
    dt: datetime
    asks: tuple[tuple[float, float], ...] = ()
    bids: tuple[tuple[float, float], ...] = ()
    source: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "dt": self.dt.isoformat(),
            "asks": [[p, q] for p, q in self.asks],
            "bids": [[p, q] for p, q in self.bids],
            "source": self.source,
        }

    def ask_notional_upto(self, limit_price: float) -> float:
        """Max buy notional absorbable at ask levels <= limit_price.

        This is the residual-book capacity: how much notional can be lifted
        before pushing the price above the limit. Returns 0 when no ask
        level is at or below the limit.
        """
        if limit_price <= 0:
            return 0.0
        return sum(px * qty for px, qty in self.asks if 0 < px <= limit_price)

    def ask_qty_upto(self, limit_price: float) -> float:
        """Max shares absorbable at ask levels <= limit_price."""
        if limit_price <= 0:
            return 0.0
        return sum(qty for px, qty in self.asks if 0 < px <= limit_price)


@runtime_checkable
class IOrderBookPort(Protocol):
    """Order-book snapshot port used only for pre-trade telemetry.

    Live adapters query the KIS book; backtest adapters return None
    (no book data exists in 1m bars). Never blocks the order path:
    callers treat None as "no snapshot available".
    """

    async def get_orderbook(self, symbol: str, as_of: datetime) -> OrderBookSnapshot | None:
        return None


class IMarketDataPort(ABC):
    """Session open/close schedule, causal t-1 symbol features, and prior closes."""

    @abstractmethod
    async def get_session_schedule(self, d: date) -> SessionSchedule:
        """Returns regular-session open/close schedule (e.g., 09:00 or 10:00 open)."""

    @abstractmethod
    async def get_symbol_features(self, d: date) -> dict[str, SymbolFeatures]:
        """Returns causal t-1 ATR20/ADTO20/prev_close/NXT flags per symbol."""

    @abstractmethod
    async def get_prev_closes(self, d: date) -> dict[str, float]:
        """Returns prior trading day settled close prices keyed by 6-digit symbol."""


class IConditionSearchPort(ABC):
    """
    HTS Condition Search (`HHKST03900400`) & causal point-in-time snapshot port.
    Supports `seq` switching (`seq="0"` -> `n`, `seq="1"` -> `n OR n-1`) and
    strict regular-session `day_open`/`day_low` isolation from `08:00~08:50` premarket.
    """

    @abstractmethod
    async def poll_candidates(self, as_of: datetime, seq: str = "0") -> list[ConditionCandidate]:
        """Polls pure-price HTS candidates (`HHKST03900400` vs causal 1m emulator)."""

    @abstractmethod
    async def get_intraday_snapshot(self, symbol: str, as_of: datetime) -> IntradaySnapshot | None:
        """
        Fetches causal snapshot as of `as_of` (`FHKST01010100` `UN` -> `J` fallback).
        For NXT-eligible stocks in live: `cum_turnover` & `cum_volume` come from `"UN"`,
        while `day_open`/`day_low`/`day_high` MUST come from `"J"` (KRX) or regular
        (>= market_open_time) bars — NEVER from raw `"UN"` premarket-contaminated fields.
        """

    @abstractmethod
    async def get_recent_minute_bars(
        self, symbol: str, as_of: datetime, limit: int = 30
    ) -> list[MinuteBar]:
        """Fetches regular-session (>= market_open_time, vol > 0) 1m bars up to `as_of`."""

    async def get_krx_open_price(self, symbol: str, as_of: datetime) -> float | None:
        """
        Returns the KRX regular-session open price for `symbol` as of `as_of`, or None.

        NXT (`H0UNCNT0`) ticks never carry `krx_day_open`, so the overnight
        KRX-open gap decision needs this authoritative source instead of a
        tick price: live adapters serve the `"J"` quote `stck_oprc`
        (`FHKST01010100`, existing contract), backtest adapters serve the
        first causal regular-session bar open. Default implementation
        delegates to the wrapped inner port when present (decorators such
        as `ThrottledConditionSearchAdapter` therefore forward it), and
        otherwise returns None (caller keeps waiting / retries).
        """
        inner = getattr(self, "_inner", None)
        fn = getattr(inner, "get_krx_open_price", None) if inner is not None else None
        if callable(fn):
            return await fn(symbol, as_of)
        return None


class IRealtimeFeedPort(ABC):
    """
    Unified market event pump driving both live WS/polling and backtest simulation.
    Live routes WS TRs: NXT-eligible -> `H0UNCNT0` ("UN"), non-NXT -> `H0STCNT0` ("J").
    """

    @abstractmethod
    async def start(self) -> None:
        """Initializes stream connections / dataset prep."""

    @abstractmethod
    async def stop(self) -> None:
        """Cleanly tears down stream connections and tasks."""

    @abstractmethod
    async def subscribe(self, symbol: str, is_nxt: bool | None = None) -> bool:
        """
        Idempotently subscribes symbol across shared 40-slot WS cap (`H0UNCNT0` + `H0STCNT0`).
        - If `is_nxt is None`, resolves via NXT master / features / snapshot before WS send
          (never blindly subscribing non-NXT stocks to `H0UNCNT0`).
        - Eviction protects BOTH open held positions AND symbols with pending orders;
          returns `False` if all 40 slots are protected.
        """

    @abstractmethod
    async def unsubscribe(self, symbol: str) -> None:
        """Immediately unsubscribes disqualified, expired, or closed symbols."""

    @abstractmethod
    def active_symbols(self) -> list[str]:
        """Returns currently subscribed symbols in subscription order."""

    @abstractmethod
    def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        """
        Yields `MarketEvent` (`MinutePulseEvent`, `TickEvent`, `BarCloseEvent`) only;
        NEVER emits `OrderEvent` (canonical execution stream comes solely from `IBrokerPort`).
        Continues emitting `MinutePulseEvent` until `market_close_time` (`15:30`) even on
        zero-tick non-NXT stocks so `15:21` timeout liquidates in closing auction. In live,
        wall-clock rollover flushes quiet bars at `M+1:00.1` with `BarCloseEvent.dt = M`.
        """


class IBrokerPort(ABC):
    """
    Single canonical owner of order execution state, positions, and ambiguity mode.
    Emits all `OrderEvent` transitions via `on_execution_event` queue consumed by `runner.py`.
    `get_positions()` / `get_position()` expose shared mutable `Position` state owned by broker.
    """

    @abstractmethod
    def get_balance(self) -> AccountBalance:
        """Returns cash and mark-to-market equity."""

    @abstractmethod
    def get_positions(self) -> dict[str, Position]:
        """Returns shallow dict copy -> mutable `Position`."""

    @abstractmethod
    def get_position(self, symbol: str) -> Position | None:
        """Returns mutable `Position`, or None."""

    @abstractmethod
    async def submit_order(self, req: OrderRequest) -> OrderEvent:
        """Submits order (`PENDING` or immediate fill) and emits lifecycle `OrderEvent`s."""

    @abstractmethod
    async def cancel_order(self, order_id: str, symbol: str = "") -> bool:
        """Cancels an open order; reconciles exchange fills if cancel is rejected."""

    @abstractmethod
    async def cancel_pending(self, symbol: str | None = None) -> list[str]:
        """Cancels open pending orders (optionally filtered by symbol)."""

    @abstractmethod
    async def sync_open_orders(self) -> list[OrderEvent]:
        """Reconciles pending orders and holdings against exchange REST state."""

    @abstractmethod
    def on_execution_event(self, cb: ExecutionCallback) -> None:
        """Registers single canonical execution callback (`OrderEvent.net_pnl` set on SELL FILL)."""

    @abstractmethod
    def set_execution_mode(self, mode: ExecutionMode) -> None:
        """Controls intra-bar ambiguity (`pessimistic` | `optimistic`) in backtest; no-op in live."""

    @abstractmethod
    def on_bar(self, bar: MinuteBar) -> None:
        """Updates MTM price, HWM/LWM, and clock ref."""

    @abstractmethod
    def on_tick(self, tick: TickEvent) -> None:
        """Updates MTM price and HWM/LWM from ticks."""

    def get_pending_orders(self) -> list[OrderEvent]:
        return []

    def get_completed_trades(self) -> list[TradeRecord]:
        return []


class IRiskGuard(ABC):
    """Account-level circuit breaker guarding daily loss limits and consecutive losses."""

    @abstractmethod
    def on_day_open(self, current_date: date) -> None:
        """Resets daily realized PnL, consecutive losses, and circuit-breaker flag."""

    @abstractmethod
    def on_trade_completed(self, net_pnl: float) -> None:
        """Updates daily PnL & loss streak upon `SELL` `FILLED` `OrderEvent.net_pnl`."""

    @abstractmethod
    def validate_order(self, req: OrderRequest, balance: AccountBalance) -> bool:
        """Rejects new `BUY` orders when circuit broken; always permits `SELL` exits."""

    @property
    def is_circuit_broken(self) -> bool:
        return False


class IScannerComponent(ABC):
    """Pure synchronous candidate scanner block (<= 300 lines, Lookahead 0%, zero disk I/O)."""

    name: str = "base_scanner"
    uses_screener: bool = False
    execution_mode: ExecutionMode = "pessimistic"

    def set_execution_mode(self, mode: ExecutionMode) -> None:
        self.execution_mode = mode

    @abstractmethod
    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        """Resets daily state and registers causal metadata & session schedule."""

    @abstractmethod
    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        """Evaluates 1m bar stream and returns qualified symbols if updated."""

    @abstractmethod
    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        """Validates gap, KRX MAE guard (`execution_mode`-aware), and same-bar surge+turnover."""

    def filter_universe(self, current_date: date) -> list[str] | None:
        return None

    def is_disqualified(self, symbol: str) -> bool:
        return False

    def get_day_open(self, symbol: str) -> float | None:
        return None

    def get_prev_close(self, symbol: str) -> float | None:
        return None

    def register_day_open(
        self, symbol: str, day_open: float, krx_day_low: float = 0.0, prev_close: float = 0.0
    ) -> None:
        return None

    def effective_min_turnover(self, symbol: str) -> float:
        return float(getattr(self, "min_cum_turnover", 0.0))


class IEntryComponent(ABC):
    """Pure synchronous entry signal block (<= 300 lines, Bar 0 causal & KRX tick compliant)."""

    name: str = "base_entry"

    @abstractmethod
    def on_day_open(
        self,
        current_date: date,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
    ) -> None:
        """Resets daily single-fire state, ATR20 features, and session schedule."""

    @abstractmethod
    def evaluate_entry(
        self,
        symbol: str,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
        context_state: dict[str, Any] | None = None,
    ) -> EntrySignal | None:
        """Evaluates breakout without `bar.close` dependency; aligns to KRX ticks."""

    def register_day_open(self, symbol: str, price: float) -> None:
        return None

    def rollback_entered_symbol(self, symbol: str) -> None:
        return None


class IExitComponent(ABC):
    """Pure synchronous exit policy block (<= 300 lines, monotonic ratchet SL & Dual-Bounds)."""

    name: str = "base_exit"
    execution_mode: ExecutionMode = "pessimistic"
    hard_timeout: time | None = time(15, 21)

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
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        """Resets per-day exit state and session schedule."""

    @abstractmethod
    def on_position_opened(self, position: Position) -> None:
        """Initializes Phase 1 emergency SL and dynamic TP targets upon fill."""

    def elevate_to_phase2(self, position: Position, ref_bar: MinuteBar | None = None) -> None:
        """Syncs completed Bar 0 ref_bar metadata and elevates Phase 1 -> Phase 2 monotonically."""
        return

    @abstractmethod
    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        """Evaluates bar/tick exit rules (Phase 1 emergency SL vs Phase 2+ trailing/TP/timeout)."""

    def planned_live_exit_actions(
        self, positions: dict[str, Position], dt: datetime
    ) -> list[tuple[ExitSignal, bool]]:
        """Returns scheduled `(ExitSignal, cancel_existing_sells)` actions for live wall-clock pulse `dt`."""
        return []


class IAuditSink(ABC):
    """Structured audit trail sink for live/backtest reconciliation (zero-overhead when NullAuditSink)."""

    @abstractmethod
    def emit(self, event_type: str, dt: datetime, symbol: str = "", **data: Any) -> None:
        """Emits a structured audit event."""

    def close(self) -> None:
        """Flushes and closes any underlying sink resources."""
        return


from v4.ports_ext import IPositionStore, IScreenerPort  # noqa: E402, F401
