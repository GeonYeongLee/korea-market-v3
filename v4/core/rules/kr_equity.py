"""Korean KRX + Nextrade Equity Market Rules and Statutory Tick Mathematics."""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import time
from typing import Optional, Tuple

from v4.core.assets import AssetClass, Currency, RoundingMode
from v4.core.models.order import OrderSide, OrderType
from v4.core.rules.base import IMarketRules, SessionWindow, resolve_round_op


def get_krx_tick_size(price: float) -> int:
    """Statutory KRX equity tick increment."""
    p = abs(price)
    if p < 2_000:
        return 1
    if p < 5_000:
        return 5
    if p < 20_000:
        return 10
    if p < 50_000:
        return 50
    if p < 200_000:
        return 100
    if p < 500_000:
        return 500
    return 1_000


def round_to_krx_tick(
    price: float,
    side: str = "BUY",
    round_mode: Optional[str] = None,
) -> int:
    """Rounds `price` to valid KRX integer tick (`floor` for passive BUY, `ceil` for passive SELL)."""
    if price <= 0.0 or not math.isfinite(price):
        return 0
    tick = get_krx_tick_size(price)
    op = (round_mode or ("floor" if side.upper() == "BUY" else "ceil")).lower()
    if op == "floor":
        return int(math.floor(price / tick) * tick)
    if op == "ceil":
        return int(math.ceil(price / tick) * tick)
    if op == "round":
        return int(round(price / tick) * tick)
    raise ValueError(f"Invalid round_mode: {round_mode!r}")


def add_krx_ticks(price: float, ticks: int, side: str = "BUY") -> int:
    curr = round_to_krx_tick(price, side=side)
    for _ in range(abs(ticks)):
        step = get_krx_tick_size(curr)
        curr = (curr + step) if ticks > 0 else max(1, curr - step)
    return curr


def shift_from_0900(base_t: time, market_open_time: time) -> time:
    """Shifts a 09:00-relative KRX session schedule time for late-open days (e.g. 10:00)."""
    delta_sec = (market_open_time.hour - 9) * 3600 + market_open_time.minute * 60 + market_open_time.second
    base_sec = base_t.hour * 3600 + base_t.minute * 60 + base_t.second
    total = max(0, min(23 * 3600 + 59 * 60 + 59, base_sec + delta_sec))
    return time(total // 3600, (total % 3600) // 60, total % 60)


@dataclass(frozen=True)
class KrxEquityMarketRules(IMarketRules):
    """KRX + NXT statutory equity market rules."""

    commission_rate: float = 0.00014
    tax_rate: float = 0.0018
    asset_class: AssetClass = AssetClass.KR_EQUITY
    currency: Currency = Currency.KRW
    contract_multiplier: float = 1.0

    def tick_size(self, price: float) -> float:
        return float(get_krx_tick_size(price))

    def round_price(
        self,
        price: float,
        side: str = "BUY",
        mode: RoundingMode = RoundingMode.PASSIVE,
    ) -> float:
        op = resolve_round_op(side, mode)
        return float(round_to_krx_tick(price, side=side, round_mode=op))

    def compute_fees(
        self, side: OrderSide, exec_price: float, quantity: int, venue: str = ""
    ) -> Tuple[float, float]:
        notional = self.notional_value(exec_price, quantity)
        return notional * self.commission_rate, (notional * self.tax_rate if side == OrderSide.SELL else 0.0)

    def default_sessions(
        self, market_open: time = time(9, 0), market_close: time = time(15, 30)
    ) -> Tuple[SessionWindow, ...]:
        wins = []
        if market_open == time(9, 0):
            wins.append(SessionWindow("NXT_PREMARKET", "NXT", time(8, 0), time(8, 50), allowed_order_types=(OrderType.LIMIT,)))
        auction_start = time(8, 50) if market_open == time(9, 0) else time(9, 50)
        wins.append(SessionWindow("KRX_OPEN_AUCTION", "KRX", auction_start, market_open))
        reg_end = time(15, 20) if market_close >= time(15, 20) else market_close
        wins.append(
            SessionWindow(
                "KRX_REGULAR", "KRX", market_open, reg_end,
                allowed_order_types=(OrderType.LIMIT, OrderType.MARKET, OrderType.BEST_LIMIT),
            )
        )
        if market_close >= time(15, 20):
            wins.append(SessionWindow("KRX_CLOSE_AUCTION", "KRX", time(15, 20), market_close))
        return tuple(wins)
