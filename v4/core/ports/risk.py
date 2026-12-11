"""Pure Account-Level Circuit Breaker Contract (`IRiskGuard` & `DailyRiskGuard`)."""
from __future__ import annotations

import math
from abc import ABC, abstractmethod
from datetime import date

from v4.core.assets import AssetClass, Currency
from v4.core.models.order import OrderRequest
from v4.core.models.portfolio import AccountBalance


class IRiskGuard(ABC):
    """Account-level circuit breaker guarding daily loss limits and loss streaks."""

    @abstractmethod
    def on_day_open(self, current_date: date) -> None: ...

    @abstractmethod
    def on_trade_completed(self, net_pnl: float) -> None: ...

    @abstractmethod
    def validate_order(self, req: OrderRequest, balance: AccountBalance) -> bool: ...

    @property
    @abstractmethod
    def is_circuit_broken(self) -> bool: ...


class DailyRiskGuard(IRiskGuard):
    """Strict pure state-machine circuit breaker across all asset classes and trade directions."""

    def __init__(
        self,
        *,
        currency: Currency,
        max_daily_loss: float,
        max_consecutive_losses: int = 2,
    ) -> None:
        if not isinstance(currency, Currency):
            raise ValueError(f"Explicit Currency enum required, got {currency!r}")
        if not math.isfinite(max_daily_loss) or max_daily_loss <= 0.0:
            raise ValueError("max_daily_loss must be finite and > 0")
        if int(max_consecutive_losses) < 1:
            raise ValueError("max_consecutive_losses must be >= 1")
        self.currency = currency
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
        if self._daily_realized_pnl <= -self.max_daily_loss or self._consecutive_losses >= self.max_consecutive_losses:
            self._circuit_broken = True

    def validate_order(self, req: OrderRequest, balance: AccountBalance) -> bool:
        if not self._circuit_broken:
            return True
        if req.reduce_only or not req.is_entry:
            return True
        # Ensure asset_class is a recognized AssetClass value; new entries are always blocked when broken.
        AssetClass(req.asset_class)
        return False

    @property
    def is_circuit_broken(self) -> bool:
        return self._circuit_broken
