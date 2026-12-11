"""Korean KRX Index & Single-Stock Futures Policies and Instrument Specifications."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, time, timedelta
from typing import Optional, Tuple

from v4.core.assets import AssetClass, Currency, InstrumentSpec
from v4.core.models.market import SessionSchedule
from v4.core.rules.base import IContractPolicy, format_year_suffix

_YEAR_CODES_KRX = "ABCDEFGHIJKLMNPQRSTUVWXYZ"
_MONTH_CODES = {1: "1", 2: "2", 3: "3", 4: "4", 5: "5", 6: "6", 7: "7", 8: "8", 9: "9", 10: "A", 11: "B", 12: "C"}
_CODE_TO_M = {v: k for k, v in _MONTH_CODES.items()}


def second_thursday_of_month(year: int, month: int) -> date:
    first_day = date(year, month, 1)
    offset = (3 - first_day.weekday()) % 7
    return first_day + timedelta(days=offset + 7)


@dataclass(frozen=True)
class KrxIndexFuturesPolicy(IContractPolicy):
    """KRX Index Futures policy supporting quarterly (`101`, Mar/Jun/Sep/Dec) and monthly (`105`) series."""

    quarterly_only: bool = True
    roll_days_before_expiry: int = 1

    def expiry_date(self, year: int, month: int) -> date:
        return second_thursday_of_month(year, month)

    def resolve_front_month(
        self, symbol_root: str, as_of: date, year_digits: int = 1
    ) -> Tuple[str, str]:
        months = (3, 6, 9, 12) if self.quarterly_only else tuple(range(1, 13))
        year = as_of.year
        for m in months:
            roll_dt = self.expiry_date(year, m) - timedelta(days=self.roll_days_before_expiry)
            if as_of < roll_dt:
                return f"{symbol_root}{_MONTH_CODES[m]}{format_year_suffix(year, year_digits)}", f"{year}{m:02d}"
        next_y = year + 1
        first_m = months[0]
        return f"{symbol_root}{_MONTH_CODES[first_m]}{format_year_suffix(next_y, year_digits)}", f"{next_y}{first_m:02d}"

    def parse_contract_month(
        self,
        local_symbol: str,
        ref_year: int,
        *,
        year_digits: Optional[int] = None,
        symbol_root: Optional[str] = None,
    ) -> str:
        s = local_symbol.strip().upper()
        target_digits = year_digits
        if target_digits is not None and target_digits not in (1, 2, 4):
            raise ValueError(f"Unsupported year_digits={year_digits!r}; expected 1, 2, or 4")
        if symbol_root is not None:
            root_u = symbol_root.strip().upper()
            if s.startswith(root_u):
                suffix = s[len(root_u) :]
                if len(suffix) in (2, 3, 5) and suffix[0] in _CODE_TO_M and suffix[1:].isdigit():
                    inferred = len(suffix) - 1
                    if target_digits is not None and inferred != target_digits:
                        raise ValueError(f"KRX suffix {suffix!r} does not match year_digits={target_digits}")
                    target_digits = inferred
                else:
                    raise ValueError(f"Invalid KRX futures suffix for root {symbol_root!r}: {local_symbol!r}")

        if target_digits == 4 or (target_digits is None and len(s) >= 8 and s[-5] in _CODE_TO_M and s[-4:].isdigit()):
            if len(s) < 8 or s[-5] not in _CODE_TO_M or not s[-4:].isdigit():
                raise ValueError(f"Invalid 4-digit KRX futures symbol: {local_symbol!r}")
            return f"{int(s[-4:]):04d}{_CODE_TO_M[s[-5]]:02d}"

        if target_digits == 2 or (target_digits is None and len(s) >= 6 and s[-3] in _CODE_TO_M and s[-2:].isdigit()):
            if len(s) < 6 or s[-3] not in _CODE_TO_M or not s[-2:].isdigit():
                raise ValueError(f"Invalid 2-digit KRX futures symbol: {local_symbol!r}")
            century = (ref_year // 100) * 100
            y = min((century - 100 + int(s[-2:]), century + int(s[-2:]), century + 100 + int(s[-2:])), key=lambda c: abs(c - ref_year))
            return f"{y}{_CODE_TO_M[s[-3]]:02d}"

        if len(s) >= 4 and s[-2] in _CODE_TO_M and s[-1].isdigit():
            month = _CODE_TO_M[s[-2]]
            decade = (ref_year // 10) * 10
            d_val = int(s[-1])
            y = min((decade - 10 + d_val, decade + d_val, decade + 10 + d_val), key=lambda cand: (abs(cand - ref_year), -cand))
            return f"{y}{month:02d}"
        raise ValueError(f"Invalid KRX futures symbol: {local_symbol!r}")


class KrxStockFuturesPolicy(KrxIndexFuturesPolicy):
    """KRX single-stock futures monthly/quarterly expiration policy."""


def krx_kospi200_spec() -> InstrumentSpec:
    return InstrumentSpec(
        symbol_root="101",
        asset_class=AssetClass.KR_FUTURE,
        currency=Currency.KRW,
        exchange="KRX",
        tick_size=0.05,
        point_value=250_000.0,
        commission_per_side=1_500.0,
        initial_margin=15_000_000.0,
        price_group="KRX_K200",
        session_schedule=SessionSchedule(
            trade_date=date(2000, 1, 1),
            market_open_time=time(8, 45),
            market_close_time=time(15, 45),
            timezone="Asia/Seoul",
            crosses_midnight=False,
        ),
        rollover_policy="KRX_QUARTERLY",
    )


def krx_mini_kospi200_spec() -> InstrumentSpec:
    return InstrumentSpec(
        symbol_root="105",
        asset_class=AssetClass.KR_FUTURE,
        currency=Currency.KRW,
        exchange="KRX",
        tick_size=0.05,
        point_value=50_000.0,
        commission_per_side=300.0,
        initial_margin=3_000_000.0,
        price_group="KRX_K200",
        session_schedule=SessionSchedule(
            trade_date=date(2000, 1, 1),
            market_open_time=time(8, 45),
            market_close_time=time(15, 45),
            timezone="Asia/Seoul",
            crosses_midnight=False,
        ),
        rollover_policy="KRX_MONTHLY",
    )


def krx_stock_future_spec(
    root: str,
    *,
    tick_size: float = 10.0,
    point_value: float = 10.0,
    commission_per_side: float = 100.0,
    initial_margin: float = 200_000.0,
) -> InstrumentSpec:
    return InstrumentSpec(
        symbol_root=root,
        asset_class=AssetClass.KR_FUTURE,
        currency=Currency.KRW,
        exchange="KRX",
        tick_size=tick_size,
        point_value=point_value,
        commission_per_side=commission_per_side,
        initial_margin=initial_margin,
        session_schedule=SessionSchedule(
            trade_date=date(2000, 1, 1),
            market_open_time=time(9, 0),
            market_close_time=time(15, 45),
            timezone="Asia/Seoul",
            crosses_midnight=False,
        ),
        rollover_policy="KRX_MONTHLY",
    )
