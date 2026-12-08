"""
Live TP Limit-Exit Policy & Timeout/Adverse-Drop Market Fallback Tracker.
Upgrades bar-close TP exits to `LIMIT (close - 1 KRX tick)` in live mode while leaving
strategy/backtest exit logic and intra-bar SL immediate MARKET execution untouched.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Dict, FrozenSet, List, Optional, Tuple

from core.krx_ticks import get_krx_tick_size, round_to_krx_tick
from v4.models import OrderType


def step_down_krx_tick(price: float, ticks: int = 1) -> int:
    """Rounds `price` down to valid KRX tick and steps down `ticks` increments across tier boundaries."""
    curr = round_to_krx_tick(price, side="SELL", round_mode="floor")
    if curr <= 0:
        return 0
    for _ in range(max(0, int(ticks))):
        if curr <= 1:
            break
        curr = max(1, curr - get_krx_tick_size(curr - 1))
    return curr


@dataclass(frozen=True)
class TpLimitExitPolicy:
    """Data-backed parameters for bar-close TP limit-sell + short market fallback."""

    eligible_reasons: FrozenSet[str] = frozenset({
        "REALTIME_TP_FALLBACK_STOP",
        "SMART_TP_CLOSE_1M_NORMAL",
        "SMART_STEP_UP_MATURED_EXIT",
    })
    ticks_below_close: int = 1
    timeout_sec: float = 15.0
    adverse_drop_pct: float = 0.010


@dataclass(frozen=True)
class PendingLimitExit:
    order_id: str
    symbol: str
    limit_price: float
    tag: str
    submitted_at: datetime


class LimitExitTracker:
    """Plans live TP limit upgrades and tracks active resting exits for MARKET fallback."""

    def __init__(self, enabled: bool = False, policy: Optional[TpLimitExitPolicy] = None) -> None:
        self.enabled = bool(enabled)
        self.policy = policy or TpLimitExitPolicy()
        self._active: Dict[str, PendingLimitExit] = {}

    def reset_day(self) -> None:
        self._active.clear()

    def plan(
        self, order_type: OrderType, price: Optional[float], tag: str, is_auction: bool
    ) -> Tuple[OrderType, Optional[float], bool]:
        if (
            self.enabled
            and not is_auction
            and order_type == OrderType.MARKET
            and tag in self.policy.eligible_reasons
            and price is not None
            and price > 0.0
        ):
            lim = float(step_down_krx_tick(price, self.policy.ticks_below_close))
            if lim > 0.0:
                return OrderType.LIMIT, lim, True
        return order_type, price, False

    def track(
        self, order_id: str, symbol: str, limit_price: float, tag: str, submitted_at: datetime
    ) -> None:
        self._active[order_id] = PendingLimitExit(order_id, symbol, limit_price, tag, submitted_at)

    def retrack(self, entry: PendingLimitExit) -> None:
        self._active[entry.order_id] = entry

    def discard(self, order_id: str) -> None:
        self._active.pop(order_id, None)

    def pop_due(
        self, now_dt: datetime, *, symbol: Optional[str] = None, tick_price: Optional[float] = None
    ) -> List[PendingLimitExit]:
        due: List[PendingLimitExit] = []
        for oid, entry in list(self._active.items()):
            if symbol is not None and entry.symbol != symbol:
                continue
            timed_out = (now_dt - entry.submitted_at).total_seconds() >= self.policy.timeout_sec
            adverse = (
                tick_price is not None
                and tick_price > 0.0
                and tick_price <= entry.limit_price * (1.0 - self.policy.adverse_drop_pct)
            )
            if timed_out or adverse:
                due.append(self._active.pop(oid))
        return due
