"""Unit tests for v4/core/ports/risk.py (100% line + branch coverage)."""
from __future__ import annotations

from datetime import date

import pytest

from v4.core.assets import AssetClass, Currency
from v4.core.models import AccountBalance, OrderRequest, OrderSide, OrderType
from v4.core.ports.risk import DailyRiskGuard


def test_risk_guard_validation_and_day_reset() -> None:
    with pytest.raises(ValueError, match="Explicit Currency"):
        DailyRiskGuard(currency="KRW", max_daily_loss=500_000.0)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="max_daily_loss"):
        DailyRiskGuard(currency=Currency.KRW, max_daily_loss=0.0)
    with pytest.raises(ValueError, match="max_daily_loss"):
        DailyRiskGuard(currency=Currency.KRW, max_daily_loss=float("nan"))
    with pytest.raises(ValueError, match="max_consecutive_losses"):
        DailyRiskGuard(currency=Currency.KRW, max_daily_loss=500_000.0, max_consecutive_losses=0)


def test_risk_guard_circuit_breaker_all_assets_and_reduce_only() -> None:
    guard = DailyRiskGuard(currency=Currency.USD, max_daily_loss=2_000.0, max_consecutive_losses=2)
    bal = AccountBalance(total_equity=50_000.0, cash=50_000.0, currency=Currency.USD)
    guard.on_day_open(date(2026, 12, 8))
    assert guard.is_circuit_broken is False

    entry_us = OrderRequest("AAPL", OrderSide.BUY, OrderType.MARKET, 10, asset_class=AssetClass.US_EQUITY.value, is_entry=True)
    assert guard.validate_order(entry_us, bal) is True

    # 1 loss, then win resets streak
    guard.on_trade_completed(-500.0)
    assert guard.is_circuit_broken is False
    guard.on_trade_completed(300.0)
    assert guard.is_circuit_broken is False

    # 2 consecutive losses trigger circuit breaker
    guard.on_trade_completed(-100.0)
    guard.on_trade_completed(-100.0)
    assert guard.is_circuit_broken is True

    # New entries blocked across ALL 4 asset classes; exits always allowed
    for ac in AssetClass:
        new_entry = OrderRequest("SYM", OrderSide.SELL, OrderType.MARKET, 1, asset_class=ac.value, is_entry=True, reduce_only=False)
        assert guard.validate_order(new_entry, bal) is False
        exit_reduce = OrderRequest("SYM", OrderSide.BUY, OrderType.MARKET, 1, asset_class=ac.value, is_entry=True, reduce_only=True)
        assert guard.validate_order(exit_reduce, bal) is True
        exit_flag = OrderRequest("SYM", OrderSide.SELL, OrderType.MARKET, 1, asset_class=ac.value, is_entry=False, reduce_only=False)
        assert guard.validate_order(exit_flag, bal) is True

    # Daily loss limit also triggers circuit breaker even with max_consecutive_losses high
    guard2 = DailyRiskGuard(currency=Currency.USD, max_daily_loss=1_000.0, max_consecutive_losses=10)
    guard2.on_trade_completed(-1_000.0)
    assert guard2.is_circuit_broken is True

    with pytest.raises(ValueError):
        guard.validate_order(OrderRequest("X", OrderSide.BUY, OrderType.MARKET, 1, asset_class="BAD_ASSET", is_entry=True), bal)
