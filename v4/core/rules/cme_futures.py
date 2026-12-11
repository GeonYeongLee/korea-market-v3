"""CME US Index Futures Rules and Y2030-Safe Quarterly Contract Policy."""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, time, timedelta
from typing import Tuple

from v4.core.assets import AssetClass, Currency, InstrumentSpec, RoundingMode
from v4.core.models.order import OrderSide, OrderType
from v4.core.models.market import SessionSchedule
from v4.core.rules.base import IContractPolicy, IMarketRules, SessionWindow, format_year_suffix, resolve_round_op

_QUARTERLY_CODES = {3: "H", 6: "M", 9: "U", 12: "Z"}
_CODE_TO_MONTH = {"H": 3, "M": 6, "U": 9, "Z": 12}


def third_friday_of_month(year: int, month: int) -> date:
    first_day = date(year, month, 1)
    offset = (4 - first_day.weekday()) % 7
    return first_day + timedelta(days=offset + 14)


@dataclass(frozen=True)
class FixedTickFuturesMarketRules(IMarketRules):
    """Fixed-tick futures rules respecting canonical PASSIVE/ADVERSE/NEAREST rounding."""

    tick_size_val: float = 0.25
    contract_multiplier: float = 20.0
    commission_per_contract: float = 2.05
    initial_margin: float = 20_000.0
    session_start: time = time(18, 0)
    session_end: time = time(17, 0)
    crosses_midnight: bool = True
    venue: str = "CME"
    asset_class: AssetClass = AssetClass.US_FUTURE
    currency: Currency = Currency.USD

    def tick_size(self, price: float) -> float:
        return self.tick_size_val

    def round_price(
        self,
        price: float,
        side: str = "BUY",
        mode: RoundingMode = RoundingMode.PASSIVE,
    ) -> float:
        if price <= 0.0 or not math.isfinite(price):
            return 0.0
        op = resolve_round_op(side, mode)
        units = price / self.tick_size_val
        if op == "floor":
            snapped = math.floor(units + 1e-9) * self.tick_size_val
        elif op == "ceil":
            snapped = math.ceil(units - 1e-9) * self.tick_size_val
        else:
            snapped = round(units) * self.tick_size_val
        return round(snapped, 6 if self.tick_size_val < 0.01 else 4)

    def compute_fees(
        self, side: OrderSide, exec_price: float, quantity: int, venue: str = ""
    ) -> Tuple[float, float]:
        return self.commission_per_contract * abs(int(quantity)), 0.0

    def default_sessions(
        self, market_open: time = time(18, 0), market_close: time = time(17, 0)
    ) -> Tuple[SessionWindow, ...]:
        return (
            SessionWindow(
                "FUTURES_MAIN", self.venue, self.session_start, self.session_end,
                crosses_midnight=self.crosses_midnight,
                allowed_order_types=(OrderType.LIMIT, OrderType.MARKET, OrderType.STOP, OrderType.STOP_LIMIT),
            ),
        )


@dataclass(frozen=True)
class CmeFuturesPolicy(IContractPolicy):
    """CME equity index quarterly contract schedule (rolls 8 calendar days before 3rd Friday)."""

    roll_days_before_expiry: int = 8

    def expiry_date(self, year: int, month: int) -> date:
        return third_friday_of_month(year, month)

    def resolve_front_month(
        self, symbol_root: str, as_of: date, year_digits: int = 1
    ) -> Tuple[str, str]:
        year = as_of.year
        for m in (3, 6, 9, 12):
            roll_date = self.expiry_date(year, m) - timedelta(days=self.roll_days_before_expiry)
            if as_of < roll_date:
                code = _QUARTERLY_CODES[m]
                return f"{symbol_root}{code}{format_year_suffix(year, year_digits)}", f"{year}{m:02d}"
        next_y = year + 1
        return f"{symbol_root}H{format_year_suffix(next_y, year_digits)}", f"{next_y}03"

    def parse_contract_month(self, local_symbol: str, ref_year: int) -> str:
        """Parses CME local symbols (e.g., `NQH6`, `NQZ26`, `NQH0` around 2030) to `YYYYMM`."""
        s = local_symbol.strip().upper()
        m_idx = next((i for i in range(len(s) - 1, -1, -1) if s[i] in _CODE_TO_MONTH), -1)
        if m_idx < 0 or m_idx == len(s) - 1:
            raise ValueError(f"Invalid CME local_symbol: {local_symbol!r}")
        month = _CODE_TO_MONTH[s[m_idx]]
        yr_str = s[m_idx + 1 :]
        if not yr_str.isdigit():
            raise ValueError(f"Invalid CME year suffix in {local_symbol!r}")
        if len(yr_str) == 4:
            return f"{int(yr_str):04d}{month:02d}"
        if len(yr_str) == 2:
            century = (ref_year // 100) * 100
            y = min((century - 100 + int(yr_str), century + int(yr_str), century + 100 + int(yr_str)), key=lambda cand: abs(cand - ref_year))
            return f"{y}{month:02d}"
        if len(yr_str) == 1:
            decade = (ref_year // 10) * 10
            d_val = int(yr_str)
            y = min((decade - 10 + d_val, decade + d_val, decade + 10 + d_val), key=lambda cand: (abs(cand - ref_year), -cand))
            return f"{y}{month:02d}"
        raise ValueError(f"Invalid CME year suffix in {local_symbol!r}")


def cme_nq_rules(commission_per_contract: float = 2.05, initial_margin: float = 20_000.0) -> FixedTickFuturesMarketRules:
    return FixedTickFuturesMarketRules(0.25, 20.0, commission_per_contract, initial_margin=initial_margin)


def cme_mnq_rules(commission_per_contract: float = 0.62, initial_margin: float = 2_000.0) -> FixedTickFuturesMarketRules:
    return FixedTickFuturesMarketRules(0.25, 2.0, commission_per_contract, initial_margin=initial_margin)


def cme_nq_spec() -> InstrumentSpec:
    return InstrumentSpec(
        symbol_root="NQ",
        asset_class=AssetClass.US_FUTURE,
        currency=Currency.USD,
        exchange="CME",
        tick_size=0.25,
        point_value=20.0,
        commission_per_side=2.05,
        initial_margin=20_000.0,
        price_group="CME_NDX",
        session_schedule=SessionSchedule(
            trade_date=date(2000, 1, 1),
            market_open_time=time(18, 0),
            market_close_time=time(17, 0),
            timezone="US/Eastern",
            crosses_midnight=True,
        ),
        rollover_policy="CME_QUARTERLY",
    )


def cme_mnq_spec() -> InstrumentSpec:
    return InstrumentSpec(
        symbol_root="MNQ",
        asset_class=AssetClass.US_FUTURE,
        currency=Currency.USD,
        exchange="CME",
        tick_size=0.25,
        point_value=2.0,
        commission_per_side=0.62,
        initial_margin=2_000.0,
        price_group="CME_NDX",
        session_schedule=SessionSchedule(
            trade_date=date(2000, 1, 1),
            market_open_time=time(18, 0),
            market_close_time=time(17, 0),
            timezone="US/Eastern",
            crosses_midnight=True,
        ),
        rollover_policy="CME_QUARTERLY",
    )
