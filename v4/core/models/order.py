"""Pure Core Order, Signal, and Futures Action Models."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple, Union


class OrderSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"
    BEST_LIMIT = "BEST_LIMIT"
    STOP = "STOP"
    STOP_LIMIT = "STOP_LIMIT"


class OrderStatus(str, Enum):
    PENDING = "PENDING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"


@dataclass(slots=True)
class EntrySignal:
    symbol: str
    dt: datetime
    trigger_price: float
    collar_cap_price: float
    target_notional: float = 10_000_000.0
    reason: str = "MORNING_BREAKOUT"
    metadata: Dict[str, Any] = field(default_factory=dict)
    order_type: OrderType = OrderType.LIMIT
    exchange: Optional[str] = None
    is_auction: bool = False
    strategy_id: str = ""
    side: OrderSide = OrderSide.BUY


@dataclass(slots=True)
class ExitSignal:
    symbol: str
    dt: datetime
    order_type: OrderType = OrderType.MARKET
    target_price: Optional[float] = None
    reason: str = "STOP_LOSS"
    metadata: Dict[str, Any] = field(default_factory=dict)
    exchange: Optional[str] = None
    is_auction: bool = False
    strategy_id: str = ""
    side: Optional[OrderSide] = None


@dataclass(slots=True)
class OrderRequest:
    symbol: str
    side: OrderSide
    order_type: OrderType
    quantity: int
    price: Optional[float] = None
    tag: str = ""
    created_at: Optional[datetime] = None
    client_order_id: str = ""
    exchange: Optional[str] = None
    is_auction: bool = False
    strategy_id: str = ""
    asset_class: str = "KR_EQUITY"
    is_entry: bool = True
    reduce_only: bool = False
    stop_price: Optional[float] = None
    oco_group: Optional[str] = None


@dataclass(slots=True)
class OrderEvent:
    order_id: str
    symbol: str
    side: OrderSide
    status: OrderStatus
    filled_price: float = 0.0
    filled_quantity: int = 0
    dt: Optional[datetime] = None
    unfilled_quantity: int = 0
    cum_filled_quantity: int = 0
    requested_price: float = 0.0
    requested_quantity: int = 0
    commission: float = 0.0
    tax: float = 0.0
    net_pnl: float = 0.0
    submitted_at: Optional[datetime] = None
    client_order_id: str = ""
    message: str = ""
    tag: str = ""
    strategy_id: str = ""
    is_entry: bool = True
    reduce_only: bool = False


@dataclass(frozen=True, slots=True)
class FuturesContext:
    session_date: str
    bars_since_exit: int
    daily_counts: Dict[str, int]
    daily_pnl: float
    has_open_position: bool
    supports_native_stop: bool = False
    supports_modify_stop: bool = False
    supports_oco: bool = False
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class EntryIntent:
    engine: str
    direction: int
    sl_dist: float
    tp_dist: float
    max_hold: int
    eod_time: str
    allow_overnight: bool = False
    decay_start: Optional[int] = None
    decay_floor: float = 1.0
    risk_budget: float = 0.0
    max_equiv: int = 1
    order_type: OrderType = OrderType.MARKET
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class HoldAction:
    reason: str = ""


@dataclass(frozen=True, slots=True)
class UpdateStopAction:
    new_stop_price: float
    reason: str = ""


@dataclass(frozen=True, slots=True)
class ExitIntent:
    reason: str
    order_type: OrderType = OrderType.MARKET
    limit_price: Optional[float] = None


FuturesAction = Union[HoldAction, UpdateStopAction, ExitIntent]


@dataclass(slots=True)
class VectorizedSignalBatch:
    """Generic batch signal container returned by `IVectorizedFuturesStrategy.evaluate_vectorized`."""

    indices: Tuple[int, ...]
    intents: Tuple[EntryIntent, ...]
    metadata: Dict[str, Any] = field(default_factory=dict)
