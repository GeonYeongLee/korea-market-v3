"""
Account-Level Circuit Breaker for Korea Market v4.
Implements IRiskGuard with exact parity to v3 RiskManager.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from engine.interfaces import IRiskGuard
from engine.models import AccountBalance, OrderRequest, OrderSide


class DailyRiskGuard(IRiskGuard):
    """Enforces daily max realized loss and consecutive loss circuit breakers."""

    @classmethod
    def for_strategy(cls, strategy: Any) -> DailyRiskGuard:
        """Builds risk guard matching overnight vs intraday strategy contract."""
        if getattr(strategy, "allow_overnight", False):
            return cls(
                max_daily_loss=float(getattr(strategy, "total_capital", 10_000_000.0)),
                max_consecutive_losses=999,
            )
        if getattr(strategy, "strategy_id", "") == "day2_gapdown":
            return cls(
                max_daily_loss=float(getattr(strategy, "total_capital", 10_000_000.0)) * 0.12,
                max_consecutive_losses=2,
            )
        return cls()

    def __init__(
        self,
        max_daily_loss: float = 500_000.0,
        max_consecutive_losses: int = 2,
    ) -> None:
        self.max_daily_loss = float(max_daily_loss)
        self.max_consecutive_losses = int(max_consecutive_losses)
        self._daily_realized_pnl: float = 0.0
        self._consecutive_losses: int = 0
        self._circuit_broken: bool = False

    def on_day_open(self, current_date: date) -> None:
        self._daily_realized_pnl = 0.0
        self._consecutive_losses = 0
        self._circuit_broken = False

    def on_trade_completed(self, net_pnl: float) -> None:
        self._daily_realized_pnl += float(net_pnl)
        if net_pnl < 0.0:
            self._consecutive_losses += 1
        else:
            self._consecutive_losses = 0

        if self._daily_realized_pnl <= -self.max_daily_loss:
            self._circuit_broken = True
        if self._consecutive_losses >= self.max_consecutive_losses:
            self._circuit_broken = True

    def validate_order(self, req: OrderRequest, balance: AccountBalance) -> bool:
        return not (self._circuit_broken and req.side == OrderSide.BUY)

    @property
    def is_circuit_broken(self) -> bool:
        return self._circuit_broken
