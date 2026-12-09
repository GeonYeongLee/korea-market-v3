"""
Asset-Agnostic Market Rules & Session Windows for Korea Market v4.
Supports KRX Equities (KRX + NXT) and US Equity Index Futures (CME NQ/MNQ).
"""

from __future__ import annotations

import math
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import time
from enum import StrEnum

from core.krx_ticks import get_krx_tick_size, round_to_krx_tick
from v4.order_models import OrderSide, OrderType


class AssetClass(StrEnum):
    KR_EQUITY = "KR_EQUITY"
    US_FUTURE = "US_FUTURE"


@dataclass(frozen=True, slots=True)
class SessionWindow:
    """Trading session window supporting overnight midnight rollover."""

    name: str
    venue: str
    start: time
    end: time
    crosses_midnight: bool = False
    allowed_order_types: tuple[OrderType, ...] = (OrderType.LIMIT, OrderType.MARKET)

    def contains(self, t: time) -> bool:
        return (
            (t >= self.start or t < self.end)
            if self.crosses_midnight
            else (self.start <= t < self.end)
        )


class IMarketRules(ABC):
    """Asset-class tick, multiplier, fee, and session schedule rules."""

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

    @abstractmethod
    def default_sessions(
        self, market_open: time = time(9, 0), market_close: time = time(15, 30)
    ) -> tuple[SessionWindow, ...]: ...


@dataclass(frozen=True)
class KrxEquityMarketRules(IMarketRules):
    """KRX + Nextrade (NXT) statutory equity market rules."""

    commission_rate: float = 0.00014
    tax_rate: float = 0.0018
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

    def default_sessions(
        self, market_open: time = time(9, 0), market_close: time = time(15, 30)
    ) -> tuple[SessionWindow, ...]:
        wins = []
        if market_open == time(9, 0):
            wins.append(
                SessionWindow(
                    "NXT_PREMARKET",
                    "NXT",
                    time(8, 0),
                    time(8, 50),
                    allowed_order_types=(OrderType.LIMIT,),
                )
            )
        wins.append(
            SessionWindow(
                "KRX_OPEN_AUCTION",
                "KRX",
                time(8, 50) if market_open == time(9, 0) else time(9, 50),
                market_open,
            )
        )
        reg_end = time(15, 20) if market_close >= time(15, 20) else market_close
        wins.append(
            SessionWindow(
                "KRX_REGULAR",
                "KRX",
                market_open,
                reg_end,
                allowed_order_types=(OrderType.LIMIT, OrderType.MARKET, OrderType.BEST_LIMIT),
            )
        )
        if market_close >= time(15, 20):
            wins.append(SessionWindow("KRX_CLOSE_AUCTION", "KRX", time(15, 20), market_close))
        return tuple(wins)


@dataclass(frozen=True)
class FixedTickFuturesMarketRules(IMarketRules):
    """Fixed-tick USD futures rules supporting midnight-crossing CME Globex sessions."""

    tick_size_val: float = 0.25
    contract_multiplier: float = 20.0
    commission_per_contract: float = 2.10
    session_start: time = time(18, 0)
    session_end: time = time(17, 0)
    asset_class: AssetClass = AssetClass.US_FUTURE
    currency: str = "USD"

    def tick_size(self, price: float) -> float:
        return self.tick_size_val

    def round_price(self, price: float, side: str = "BUY", round_mode: str | None = None) -> float:
        if price <= 0.0:
            return 0.0
        mode = (round_mode or ("floor" if side.upper() == "BUY" else "ceil")).lower()
        units = price / self.tick_size_val
        fn = (
            math.floor(units + 1e-9)
            if mode == "floor"
            else (math.ceil(units - 1e-9) if mode == "ceil" else round(units))
        )
        return round(fn * self.tick_size_val, 8)

    def compute_fees(
        self, side: OrderSide, exec_price: float, quantity: int, venue: str = ""
    ) -> tuple[float, float]:
        return self.commission_per_contract * abs(int(quantity)), 0.0

    def default_sessions(
        self, market_open: time = time(18, 0), market_close: time = time(17, 0)
    ) -> tuple[SessionWindow, ...]:
        return (
            SessionWindow(
                "CME_GLOBEX", "CME", self.session_start, self.session_end, crosses_midnight=True
            ),
        )


def cme_nq_rules(commission_per_contract: float = 2.10) -> FixedTickFuturesMarketRules:
    return FixedTickFuturesMarketRules(0.25, 20.0, commission_per_contract)


def cme_mnq_rules(commission_per_contract: float = 0.62) -> FixedTickFuturesMarketRules:
    return FixedTickFuturesMarketRules(0.25, 2.0, commission_per_contract)
