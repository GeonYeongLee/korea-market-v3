"""US Equity Market Rules (SEC Rule 612 Ticks, Per-Share Tiered Fees, Regular & Half-Day Sessions)."""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import time
from typing import Tuple

from v4.core.assets import AssetClass, Currency, RoundingMode
from v4.core.models.order import OrderSide, OrderType
from v4.core.rules.base import IMarketRules, SessionWindow, resolve_round_op


@dataclass(frozen=True)
class UsEquityMarketRules(IMarketRules):
    """SEC Rule 612 tick rules, IBKR-like per-share commission with min/max cap, and regulatory sell fees."""

    per_share_fee: float = 0.005
    min_commission: float = 1.0
    max_commission_pct: float = 0.01
    sec_fee_rate: float = 0.0000278
    finra_taf_per_share: float = 0.000166
    finra_taf_cap: float = 8.30
    asset_class: AssetClass = AssetClass.US_EQUITY
    currency: Currency = Currency.USD
    contract_multiplier: float = 1.0

    def tick_size(self, price: float) -> float:
        return 0.01 if abs(price) >= 1.0 else 0.0001

    def round_price(
        self,
        price: float,
        side: str = "BUY",
        mode: RoundingMode = RoundingMode.PASSIVE,
    ) -> float:
        if price <= 0.0 or not math.isfinite(price):
            return 0.0
        tick = self.tick_size(price)
        op = resolve_round_op(side, mode)
        units = price / tick
        if op == "floor":
            snapped = math.floor(units + 1e-9) * tick
        elif op == "ceil":
            snapped = math.ceil(units - 1e-9) * tick
        else:
            snapped = round(units) * tick
        return round(snapped, 4 if tick < 0.01 else 2)

    def compute_fees(
        self, side: OrderSide, exec_price: float, quantity: int, venue: str = ""
    ) -> Tuple[float, float]:
        qty = abs(int(quantity))
        notional = self.notional_value(exec_price, qty)
        raw_comm = max(self.min_commission, qty * self.per_share_fee) if qty > 0 else 0.0
        comm = min(raw_comm, notional * self.max_commission_pct) if notional > 0.0 else 0.0
        if side != OrderSide.SELL or qty <= 0:
            return round(comm, 6), 0.0
        sec_fee = notional * self.sec_fee_rate
        taf = min(self.finra_taf_cap, qty * self.finra_taf_per_share)
        return round(comm, 6), round(sec_fee + taf, 6)

    def default_sessions(
        self, market_open: time = time(9, 30), market_close: time = time(16, 0)
    ) -> Tuple[SessionWindow, ...]:
        return (
            SessionWindow("US_PREMARKET", "SMART", time(4, 0), market_open, allowed_order_types=(OrderType.LIMIT,)),
            SessionWindow(
                "US_REGULAR", "SMART", market_open, market_close,
                allowed_order_types=(OrderType.LIMIT, OrderType.MARKET, OrderType.STOP, OrderType.STOP_LIMIT),
            ),
            SessionWindow("US_AFTERHOURS", "SMART", market_close, time(20, 0), allowed_order_types=(OrderType.LIMIT,)),
        )
