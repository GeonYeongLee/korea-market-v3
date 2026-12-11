"""Pure Core Position, TradeGroup, Balance, TradeRecord, and Remote Summary Models."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, Optional

from v4.core.assets import Currency


@dataclass(slots=True)
class Position:
    symbol: str
    quantity: int = 0
    avg_price: float = 0.0
    current_price: float = 0.0
    high_water_mark: float = 0.0
    low_water_mark: float = 0.0
    entry_dt: Optional[datetime] = None
    phase: int = 1
    stop_loss_price: float = 0.0
    take_profit_price: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)
    strategy_id: str = ""
    asset_class: str = "KR_EQUITY"
    venue: str = "KRX"
    contract_multiplier: float = 1.0
    direction: int = 1

    def __post_init__(self) -> None:
        base = self.avg_price if self.avg_price > 0.0 else self.current_price
        if self.high_water_mark <= 0.0 and base > 0.0:
            self.high_water_mark = base
        if self.low_water_mark <= 0.0 and base > 0.0:
            self.low_water_mark = base

    @property
    def return_pct(self) -> float:
        if self.avg_price <= 0.0:
            return 0.0
        return self.direction * ((self.current_price - self.avg_price) / self.avg_price)


@dataclass(slots=True)
class TradeGroup:
    """Multi-leg futures position group supporting independent contract months per leg."""

    group_id: str
    strategy_id: str
    engine: str
    direction: int
    entry_dt: datetime
    entry_price: float
    tp_price: float
    init_sl: float
    local_sl: float
    sl_dist: float
    max_hold: int
    eod_time: str
    allow_overnight: bool = False
    decay_start: Optional[int] = None
    decay_floor: float = 1.0
    bars_held: int = 0
    leg_contracts: Dict[str, str] = field(default_factory=dict)
    leg_quantities: Dict[str, int] = field(default_factory=dict)
    leg_entry_prices: Dict[str, float] = field(default_factory=dict)
    protective_order_ids: Dict[str, str] = field(default_factory=dict)
    tp_order_ids: Dict[str, str] = field(default_factory=dict)
    oco_group: str = ""
    strategy_state: Dict[str, Any] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class AccountBalance:
    total_equity: float
    cash: float
    positions: Dict[str, Position] = field(default_factory=dict)
    initial_capital: float = 0.0
    currency: Currency = Currency.KRW


@dataclass(slots=True)
class TradeRecord:
    trade_id: int
    symbol: str
    entry_dt: datetime
    exit_dt: datetime
    entry_price: float
    exit_price: float
    quantity: int
    side: str
    gross_pnl: float
    net_pnl: float
    return_pct: float
    holding_seconds: float
    exit_reason: str
    mfe_pct: float = 0.0
    mae_pct: float = 0.0
    strategy_id: str = ""
    asset_class: str = "KR_EQUITY"
    currency: Currency = Currency.KRW


@dataclass(frozen=True, slots=True)
class RemotePositionSummary:
    query_ok: bool
    long_qty: Dict[str, int] = field(default_factory=dict)
    short_qty: Dict[str, int] = field(default_factory=dict)

    def qty_for_direction(self, symbol: str, direction: int) -> int:
        return self.long_qty.get(symbol, 0) if direction > 0 else self.short_qty.get(symbol, 0)

    def opposite_qty_for_direction(self, symbol: str, direction: int) -> int:
        return self.short_qty.get(symbol, 0) if direction > 0 else self.long_qty.get(symbol, 0)
