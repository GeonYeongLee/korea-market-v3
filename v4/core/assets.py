"""Core Asset-Class, Currency, Tick Rounding Mode, and Instrument Specifications."""
from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum
from typing import Any, Optional


class AssetClass(str, Enum):
    KR_EQUITY = "KR_EQUITY"
    US_EQUITY = "US_EQUITY"
    KR_FUTURE = "KR_FUTURE"
    US_FUTURE = "US_FUTURE"


class Currency(str, Enum):
    KRW = "KRW"
    USD = "USD"


class RoundingMode(str, Enum):
    PASSIVE = "PASSIVE"  # Favorable limit price (BUY: floor, SELL: ceil)
    ADVERSE = "ADVERSE"  # Aggressive/stop price (BUY: ceil, SELL: floor)
    NEAREST = "NEAREST"  # Nearest tick snap


@dataclass(frozen=True, slots=True)
class InstrumentSpec:
    """Market-agnostic immutable specification for an equity or futures instrument."""

    symbol_root: str
    asset_class: AssetClass
    currency: Currency
    exchange: str
    tick_size: float
    point_value: float = 1.0
    commission_per_side: float = 0.0
    initial_margin: float = 0.0
    price_group: Optional[str] = None
    min_qty: int = 1
    qty_step: int = 1
    session_schedule: Optional[Any] = None
    rollover_policy: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.symbol_root.strip():
            raise ValueError("symbol_root must not be empty")
        if not self.exchange.strip():
            raise ValueError("exchange must not be empty")
        if not math.isfinite(self.tick_size) or self.tick_size <= 0.0:
            raise ValueError("tick_size must be finite and > 0")
        if not math.isfinite(self.point_value) or self.point_value <= 0.0:
            raise ValueError("point_value must be finite and > 0")
        if not math.isfinite(self.commission_per_side) or self.commission_per_side < 0.0:
            raise ValueError("commission_per_side must be finite and >= 0")
        if not math.isfinite(self.initial_margin) or self.initial_margin < 0.0:
            raise ValueError("initial_margin must be finite and >= 0")
        if self.min_qty < 1 or self.qty_step < 1:
            raise ValueError("min_qty and qty_step must be >= 1")
