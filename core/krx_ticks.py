"""
Korea Exchange (KRX) Statutory Tick Size and Price Rounding Utilities.
Conforms to statutory KRX equity market price increment regulations.
"""

from __future__ import annotations

import math


def get_krx_tick_size(price: float) -> int:
    """
    Returns statutory KRX tick size (호가단위) for a given stock price.

    KRX Equity Tick Table:
      - Price < 2,000 KRW            : 1 KRW
      - 2,000 <= Price < 5,000 KRW   : 5 KRW
      - 5,000 <= Price < 20,000 KRW  : 10 KRW
      - 20,000 <= Price < 50,000 KRW : 50 KRW
      - 50,000 <= Price < 200,000 KRW: 100 KRW
      - 200,000 <= Price < 500,000 KRW: 500 KRW
      - Price >= 500,000 KRW         : 1,000 KRW
    """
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
    round_mode: str | None = None,
) -> int:
    """
    Rounds a floating-point target price to the nearest valid KRX tick increment.

    Args:
        price: Raw target price (e.g. 52350.7).
        side: Order side ('BUY' or 'SELL').
        round_mode: 'floor', 'ceil', or 'round'.
                    If None:
                      - BUY defaults to 'floor' (never exceed limit buying price).
                      - SELL defaults to 'ceil' (never sell below limit selling price).

    Returns:
        Exact integer price compliant with KRX tick tables.
    """
    if price <= 0:
        return 0

    tick = get_krx_tick_size(price)

    if round_mode is None:
        round_mode = "floor" if side.upper() == "BUY" else "ceil"

    round_mode = round_mode.lower()
    if round_mode == "floor":
        return int(math.floor(price / tick) * tick)
    if round_mode == "ceil":
        return int(math.ceil(price / tick) * tick)
    if round_mode == "round":
        return int(round(price / tick) * tick)
    raise ValueError(f"Invalid round_mode: {round_mode}. Must be 'floor', 'ceil', or 'round'.")


def step_krx_tick(price: float, ticks: int, side: str = "BUY") -> int:
    """Steps a price by `ticks` KRX increments, handling tier boundaries accurately."""
    curr = round_to_krx_tick(price, side=side)
    for _ in range(abs(ticks)):
        if ticks > 0:
            curr += get_krx_tick_size(curr)
        else:
            # Below a tier boundary (e.g. 5,000 -> 4,995), the lower tier governs the step.
            curr = max(1, curr - get_krx_tick_size(curr - 1))
    return curr


def krx_upper_limit_price(prev_close: float) -> float:
    """Returns statutory KRX +30% upper-limit price floored to a valid BUY tick."""
    if prev_close <= 0.0:
        return 0.0
    return float(round_to_krx_tick(prev_close * 1.30, side="BUY", round_mode="floor"))
