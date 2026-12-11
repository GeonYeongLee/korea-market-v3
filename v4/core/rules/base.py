"""Abstract Market Rules and Futures Contract Policy Interfaces."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, time
from typing import Tuple

from v4.core.assets import AssetClass, Currency, RoundingMode
from v4.core.models.order import OrderSide, OrderType


def resolve_round_op(side: str, mode: RoundingMode) -> str:
    """Translates `(side, RoundingMode)` into canonical `'floor' | 'ceil' | 'round'`."""
    if mode == RoundingMode.NEAREST:
        return "round"
    is_buy = side.upper() == "BUY"
    if mode == RoundingMode.PASSIVE:
        return "floor" if is_buy else "ceil"
    return "ceil" if is_buy else "floor"


def format_year_suffix(year: int, year_digits: int) -> str:
    """Formats contract year as 1-, 2-, or 4-digit suffix."""
    if year_digits == 1:
        return str(year)[-1]
    if year_digits == 2:
        return f"{year % 100:02d}"
    if year_digits == 4:
        return f"{year:04d}"
    raise ValueError(f"Unsupported year_digits={year_digits!r}; expected 1, 2, or 4")


@dataclass(frozen=True, slots=True)
class SessionWindow:
    name: str
    venue: str
    start: time
    end: time
    crosses_midnight: bool = False
    allowed_order_types: Tuple[OrderType, ...] = (OrderType.LIMIT, OrderType.MARKET)

    def contains(self, t: time) -> bool:
        if self.crosses_midnight:
            return t >= self.start or t < self.end
        return self.start <= t < self.end


class IMarketRules(ABC):
    asset_class: AssetClass
    currency: Currency
    contract_multiplier: float = 1.0

    @abstractmethod
    def tick_size(self, price: float) -> float: ...

    @abstractmethod
    def round_price(
        self,
        price: float,
        side: str = "BUY",
        mode: RoundingMode = RoundingMode.PASSIVE,
    ) -> float: ...

    def notional_value(self, price: float, quantity: int) -> float:
        return float(price) * int(quantity) * self.contract_multiplier

    @abstractmethod
    def compute_fees(
        self, side: OrderSide, exec_price: float, quantity: int, venue: str = ""
    ) -> Tuple[float, float]: ...

    @abstractmethod
    def default_sessions(
        self, market_open: time = time(9, 0), market_close: time = time(15, 30)
    ) -> Tuple[SessionWindow, ...]: ...


class IContractPolicy(ABC):
    """Contract resolution, expiration, and rollover schedule policy for futures roots."""

    @abstractmethod
    def resolve_front_month(
        self, symbol_root: str, as_of: date, year_digits: int = 1
    ) -> Tuple[str, str]: ...

    @abstractmethod
    def expiry_date(self, year: int, month: int) -> date: ...

    @abstractmethod
    def parse_contract_month(self, local_symbol: str, ref_year: int) -> str: ...
