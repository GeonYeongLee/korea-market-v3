"""
KRX Equity Market Rules for Korea Market v4 (KRX + NXT).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import StrEnum

from core.krx_ticks import get_krx_tick_size, round_to_krx_tick
from engine.order_models import OrderSide

DEFAULT_COMMISSION_RATE = 0.00014
DEFAULT_SELL_TAX_RATE = 0.0018


class AssetClass(StrEnum):
    KR_EQUITY = "KR_EQUITY"


class IMarketRules(ABC):
    """Asset-class tick, multiplier, and fee rules."""

    asset_class: AssetClass
    currency: str
    contract_multiplier: float = 1.0

    @abstractmethod
    def tick_size(self, price: float) -> float: ...

    @abstractmethod
    def round_price(
        self, price: float, side: str = "BUY", round_mode: str | None = None
    ) -> float: ...

    def notional_value(self, price: float, quantity: int) -> float:
        return float(price) * int(quantity) * self.contract_multiplier

    @abstractmethod
    def compute_fees(
        self, side: OrderSide, exec_price: float, quantity: int, venue: str = ""
    ) -> tuple[float, float]: ...


@dataclass(frozen=True)
class KrxEquityMarketRules(IMarketRules):
    """KRX + Nextrade (NXT) statutory equity market rules."""

    commission_rate: float = DEFAULT_COMMISSION_RATE
    tax_rate: float = DEFAULT_SELL_TAX_RATE
    asset_class: AssetClass = AssetClass.KR_EQUITY
    currency: str = "KRW"
    contract_multiplier: float = 1.0

    def tick_size(self, price: float) -> float:
        return float(get_krx_tick_size(price))

    def round_price(self, price: float, side: str = "BUY", round_mode: str | None = None) -> float:
        return float(round_to_krx_tick(price, side=side, round_mode=round_mode))

    def compute_fees(
        self, side: OrderSide, exec_price: float, quantity: int, venue: str = ""
    ) -> tuple[float, float]:
        notional = self.notional_value(exec_price, quantity)
        return notional * self.commission_rate, (
            notional * self.tax_rate if side == OrderSide.SELL else 0.0
        )
