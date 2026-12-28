"""
Order, Signal, Position & Account Data Models for Korea Market v4.
Slotted dataclasses and str-Enums shared across broker adapters, strategy components, and audit harness.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any


class OrderSide(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(StrEnum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"
    BEST_LIMIT = "BEST_LIMIT"


class OrderStatus(StrEnum):
    PENDING = "PENDING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"


@dataclass(slots=True)
class EntrySignal:
    """Emitted by IEntryComponent when entry conditions hold."""

    symbol: str
    dt: datetime
    trigger_price: float
    collar_cap_price: float
    target_notional: float = 10_000_000.0
    reason: str = "MORNING_BREAKOUT"
    metadata: dict[str, Any] = field(default_factory=dict)
    order_type: OrderType = OrderType.LIMIT
    exchange: str | None = None
    is_auction: bool = False
    strategy_id: str = ""


@dataclass(slots=True)
class ExitSignal:
    """Emitted by IExitComponent when a position must be liquidated."""

    symbol: str
    dt: datetime
    order_type: OrderType = OrderType.MARKET
    target_price: float | None = None
    reason: str = "STOP_LOSS"
    metadata: dict[str, Any] = field(default_factory=dict)
    exchange: str | None = None
    is_auction: bool = False
    strategy_id: str = ""


@dataclass(slots=True)
class OrderRequest:
    """
    Order submission request sent from unified runner to IBrokerPort.
    `price` semantics:
    - For `LIMIT`: statutory KRX-rounded limit price (`BUY`: floor, `SELL`: ceil).
    - For `MARKET`: live KIS sends `ORD_DVSN="01"`, `ORD_UNPR="0"` (ignoring `price`);
      in backtest, `price > 0` (e.g. stop/timeout target or bar ref) is used as the
      deterministic base reference before adverse slippage + tick rounding.
    """

    symbol: str
    side: OrderSide
    order_type: OrderType
    quantity: int
    price: float | None = None
    tag: str = ""
    created_at: datetime | None = None
    client_order_id: str = ""
    exchange: str | None = None
    is_auction: bool = False
    strategy_id: str = ""
    asset_class: str = "KR_EQUITY"


@dataclass(slots=True)
class OrderEvent:
    """
    Canonical broker order lifecycle notification delivered exclusively by IBrokerPort.
    `net_pnl` MUST be populated on `SELL` `FILLED` events in both backtest and live
    (`gross_pnl - sell_commission - sell_tax - pro_rata_buy_commission`) for `IRiskGuard`.
    """

    order_id: str
    symbol: str
    side: OrderSide
    status: OrderStatus
    filled_price: float = 0.0
    filled_quantity: int = 0
    dt: datetime | None = None
    unfilled_quantity: int = 0
    cum_filled_quantity: int = 0
    requested_price: float = 0.0
    requested_quantity: int = 0
    commission: float = 0.0
    tax: float = 0.0
    net_pnl: float = 0.0
    submitted_at: datetime | None = None
    client_order_id: str = ""
    message: str = ""
    tag: str = ""
    strategy_id: str = ""


@dataclass(slots=True)
class Position:
    """
    Active position state owned by IBrokerPort and mutated synchronously by IExitComponent.
    `phase == 1`: Bar 0 in-flight (ONLY `GRACE_EMERGENCY_SL` permitted).
    `phase == 2`: Bar 1+ completed ref bar (`LOCKED_SL`, `SMART_STEP_UP`, `HARD_TIMEOUT_1521`).
    """

    symbol: str
    quantity: int = 0
    avg_price: float = 0.0
    current_price: float = 0.0
    high_water_mark: float = 0.0
    low_water_mark: float = 0.0
    entry_dt: datetime | None = None
    phase: int = 1
    stop_loss_price: float = 0.0
    take_profit_price: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)
    strategy_id: str = ""
    asset_class: str = "KR_EQUITY"
    venue: str = "KRX"
    contract_multiplier: float = 1.0

    def __post_init__(self) -> None:
        base = self.avg_price if self.avg_price > 0.0 else self.current_price
        if self.high_water_mark <= 0.0 and base > 0.0:
            self.high_water_mark = base
        if self.low_water_mark <= 0.0 and base > 0.0:
            self.low_water_mark = base

    @property
    def return_pct(self) -> float:
        return (
            ((self.current_price - self.avg_price) / self.avg_price)
            if self.avg_price > 0.0
            else 0.0
        )


@dataclass(slots=True)
class AccountBalance:
    """
    Account cash & mark-to-market equity snapshot.

    `cash` is deposit cash (`ord_psbl_cash`/`dnca_tot_amt`) used for reporting/MTM.
    `orderable_cash` is the KIS max-orderable basis (`nrcvb_buy_amt` preferred,
    `max_buy_amt` fallback-only) used only for live sizing; `None`
    (backtest/fakes/unavailable) falls back to `cash`.
    """

    total_equity: float
    cash: float
    positions: dict[str, Position] = field(default_factory=dict)
    initial_capital: float = 0.0
    orderable_cash: float | None = None

    @property
    def sizing_cash(self) -> float:
        """Sizing basis: KIS max-orderable amount when present, else deposit cash."""
        return self.orderable_cash if self.orderable_cash is not None else self.cash


@dataclass(slots=True)
class TradeRecord:
    """Completed round-trip trade record for reconciliation and metrics."""

    trade_id: int
    symbol: str
    entry_dt: datetime
    exit_dt: datetime
    entry_price: float
    exit_price: float
    quantity: int
    side: str
    gross_pnl: float
    net_pnl: float
    return_pct: float
    holding_seconds: float
    exit_reason: str
    mfe_pct: float = 0.0
    mae_pct: float = 0.0
    strategy_id: str = ""
    asset_class: str = "KR_EQUITY"


# Single source of truth for KIS/broker insufficient-funds rejection detection.
BALANCE_REJECTION_TERMS: tuple[str, ...] = (
    "초과",
    "부족",
    "예수금",
    "가능금액",
    "INSUFFICIENT",
    "BALANCE",
)


def is_balance_rejection(message: str) -> bool:
    """Returns True when an order rejection message indicates insufficient buying power."""
    msg = (message or "").upper()
    return any(term in msg for term in BALANCE_REJECTION_TERMS)
