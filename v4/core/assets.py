"""Core Asset-Class, Currency, Tick Rounding Mode, and Instrument Specifications."""
from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum
from typing import Any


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
    price_group: str | None = None
    min_qty: int = 1
    qty_step: int = 1
    session_schedule: Any | None = None
    rollover_policy: str | None = None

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


CME_TICK_SIZE = 0.25
NQ_POINT_VALUE = 20.0
MNQ_POINT_VALUE = 2.0
NQ_COMM_SIDE = 2.05
MNQ_COMM_SIDE = 0.62


@dataclass(frozen=True, slots=True)
class FuturesContractSpec:
    """Primary/micro leg bundle used by futures sizing, ledger, and adapters."""

    name: str = "CME_NQ"
    primary_root: str = "NQ"
    micro_root: str | None = "MNQ"
    tick_size: float = CME_TICK_SIZE
    primary_multiplier: float = NQ_POINT_VALUE
    micro_multiplier: float = MNQ_POINT_VALUE
    primary_commission_side: float = NQ_COMM_SIDE
    micro_commission_side: float = MNQ_COMM_SIDE
    primary_margin: float = 20_000.0
    micro_margin: float = 2_000.0
    currency: str = "USD"
    timezone: str = "US/Eastern"
    market_region: str = "US"
    asset_class: str = "US_FUTURE"
    venue: str = "CME"
    rollover_enabled: bool = True

    def __post_init__(self) -> None:
        if not self.primary_root.strip():
            raise ValueError("primary_root must not be empty")
        if not math.isfinite(self.tick_size) or self.tick_size <= 0.0:
            raise ValueError("tick_size must be finite and > 0")
        if self.primary_multiplier <= 0.0 or self.micro_multiplier < 0.0:
            raise ValueError("multipliers must be positive")


def cme_nq_contract_spec() -> FuturesContractSpec:
    return FuturesContractSpec()


def krx_kospi200_contract_spec() -> FuturesContractSpec:
    return FuturesContractSpec(
        name="KRX_KOSPI200", primary_root="101", micro_root="105", tick_size=0.05,
        primary_multiplier=250_000.0, micro_multiplier=50_000.0,
        primary_commission_side=1_500.0, micro_commission_side=300.0,
        primary_margin=15_000_000.0, micro_margin=3_000_000.0,
        currency="KRW", timezone="Asia/Seoul", market_region="KR",
        asset_class="KR_FUTURE", venue="KRX",
    )


def krx_stock_future_contract_spec(
    root: str, *, tick_size: float = 10.0, multiplier: float = 10.0,
    margin: float = 200_000.0, commission_side: float = 100.0,
) -> FuturesContractSpec:
    return FuturesContractSpec(
        name=f"KRX_{root}", primary_root=root, micro_root=None, tick_size=float(tick_size),
        primary_multiplier=float(multiplier), micro_multiplier=0.0,
        primary_commission_side=float(commission_side), micro_commission_side=0.0,
        primary_margin=float(margin), micro_margin=0.0,
        currency="KRW", timezone="Asia/Seoul", market_region="KR",
        asset_class="KR_FUTURE", venue="KRX",
    )
