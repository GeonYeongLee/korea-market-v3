"""Unit tests for v4/core/rules/* (100% line + branch coverage)."""
from __future__ import annotations

from datetime import date, time

import pytest

from v4.core.assets import AssetClass, Currency, RoundingMode
from v4.core.models import OrderSide
from v4.core.rules import (
    CmeFuturesPolicy,
    FixedTickFuturesMarketRules,
    KrxEquityMarketRules,
    KrxIndexFuturesPolicy,
    KrxStockFuturesPolicy,
    SessionWindow,
    UsEquityMarketRules,
    add_krx_ticks,
    cme_mnq_rules,
    cme_mnq_spec,
    cme_nq_rules,
    cme_nq_spec,
    get_krx_tick_size,
    krx_kospi200_spec,
    krx_mini_kospi200_spec,
    krx_stock_future_spec,
    round_to_krx_tick,
    second_thursday_of_month,
    shift_from_0900,
    third_friday_of_month,
)


def test_session_window_and_krx_equity_rules() -> None:
    reg = SessionWindow("REG", "KRX", time(9, 0), time(15, 20), crosses_midnight=False)
    assert reg.contains(time(9, 0)) is True and reg.contains(time(15, 20)) is False
    ovr = SessionWindow("CME", "CME", time(18, 0), time(17, 0), crosses_midnight=True)
    assert ovr.contains(time(23, 0)) is True and ovr.contains(time(2, 0)) is True and ovr.contains(time(17, 30)) is False

    tiers = [(1_000, 1), (3_000, 5), (10_000, 10), (30_000, 50), (100_000, 100), (300_000, 500), (600_000, 1_000)]
    for px, exp_tick in tiers:
        assert get_krx_tick_size(px) == exp_tick

    assert round_to_krx_tick(0.0) == 0 and round_to_krx_tick(float("nan")) == 0
    assert round_to_krx_tick(52_340.0, "BUY", "floor") == 52_300
    assert round_to_krx_tick(52_340.0, "BUY", "ceil") == 52_400
    assert round_to_krx_tick(52_360.0, "BUY", "round") == 52_400
    with pytest.raises(ValueError, match="Invalid round_mode"):
        round_to_krx_tick(52_300.0, "BUY", "bad")

    assert add_krx_ticks(50_000.0, 2, "BUY") == 50_200
    assert add_krx_ticks(50_000.0, -2, "BUY") == 49_850
    assert shift_from_0900(time(9, 15), time(10, 0)) == time(10, 15)

    krx = KrxEquityMarketRules()
    assert krx.tick_size(50_000.0) == 100.0
    assert krx.round_price(52_340.0, "BUY", RoundingMode.PASSIVE) == 52_300.0
    assert krx.round_price(52_340.0, "BUY", RoundingMode.ADVERSE) == 52_400.0
    assert krx.round_price(52_340.0, "SELL", RoundingMode.PASSIVE) == 52_400.0
    assert krx.round_price(52_360.0, "SELL", RoundingMode.NEAREST) == 52_400.0
    assert krx.notional_value(50_000.0, 10) == 500_000.0
    c_b, t_b = krx.compute_fees(OrderSide.BUY, 50_000.0, 10)
    c_s, t_s = krx.compute_fees(OrderSide.SELL, 50_000.0, 10)
    assert c_b > 0 and t_b == 0.0 and c_s == c_b and t_s == pytest.approx(500_000.0 * 0.0018)

    w_normal = krx.default_sessions(time(9, 0), time(15, 30))
    assert len(w_normal) == 4
    w_early = krx.default_sessions(time(10, 0), time(15, 0))
    assert len(w_early) == 2


def test_us_equity_rules() -> None:
    us = UsEquityMarketRules()
    assert us.asset_class == AssetClass.US_EQUITY and us.currency == Currency.USD
    assert us.tick_size(150.0) == 0.01 and us.tick_size(0.5) == 0.0001
    assert us.round_price(0.0) == 0.0 and us.round_price(float("nan")) == 0.0
    assert us.round_price(10.004, "BUY", RoundingMode.PASSIVE) == 10.00
    assert us.round_price(10.004, "BUY", RoundingMode.ADVERSE) == 10.01
    assert us.round_price(10.006, "SELL", RoundingMode.NEAREST) == 10.01
    assert us.round_price(0.50014, "SELL", RoundingMode.PASSIVE) == 0.5002

    c_b, t_b = us.compute_fees(OrderSide.BUY, 100.0, 100)
    c_s, t_s = us.compute_fees(OrderSide.SELL, 100.0, 100)
    assert c_b == 1.0 and t_b == 0.0 and c_s == 1.0 and t_s > 0.0
    assert us.compute_fees(OrderSide.BUY, 100.0, 0) == (0.0, 0.0)
    assert len(us.default_sessions()) == 3


def test_cme_and_krx_futures_rules_and_policies() -> None:
    nq = cme_nq_rules()
    mnq = cme_mnq_rules()
    assert nq.tick_size(20_000.0) == 0.25 and mnq.contract_multiplier == 2.0
    assert nq.round_price(-1.0) == 0.0
    assert nq.round_price(20500.37, "BUY", RoundingMode.PASSIVE) == 20500.25
    assert nq.round_price(20500.37, "BUY", RoundingMode.ADVERSE) == 20500.50
    assert nq.round_price(20500.37, "SELL", RoundingMode.NEAREST) == 20500.25
    assert nq.compute_fees(OrderSide.BUY, 20000.0, 2) == (4.10, 0.0)
    assert len(nq.default_sessions()) == 1

    assert third_friday_of_month(2026, 12) == date(2026, 12, 18)
    assert second_thursday_of_month(2026, 12) == date(2026, 12, 10)

    cme = CmeFuturesPolicy()
    assert cme.resolve_front_month("NQ", date(2026, 12, 1)) == ("NQZ6", "202612")
    assert cme.resolve_front_month("NQ", date(2026, 12, 20), year_digits=2) == ("NQH27", "202703")
    assert cme.resolve_front_month("NQ", date(2026, 12, 1), year_digits=4) == ("NQZ2026", "202612")
    with pytest.raises(ValueError, match="Unsupported year_digits"):
        cme.resolve_front_month("NQ", date(2026, 12, 1), year_digits=3)
    assert cme.parse_contract_month("NQZ6", 2026) == "202612"
    assert cme.parse_contract_month("NQH0", 2029) == "203003"
    assert cme.parse_contract_month("NQH26", 2026) == "202603"
    assert cme.parse_contract_month("NQZ2026", 2026) == "202612"
    with pytest.raises(ValueError, match="Invalid CME"):
        cme.parse_contract_month("BAD", 2026)
    with pytest.raises(ValueError, match="Invalid CME year"):
        cme.parse_contract_month("NQHX", 2026)
    with pytest.raises(ValueError, match="Invalid CME year"):
        cme.parse_contract_month("NQH123", 2026)

    krx_q = KrxIndexFuturesPolicy(quarterly_only=True)
    krx_m = KrxIndexFuturesPolicy(quarterly_only=False)
    _ = KrxStockFuturesPolicy(quarterly_only=False)
    assert krx_q.resolve_front_month("101", date(2026, 12, 20)) == ("10137", "202703")
    assert krx_m.resolve_front_month("105", date(2026, 10, 1), year_digits=2) == ("105A26", "202610")
    assert krx_q.resolve_front_month("101", date(2026, 12, 1), year_digits=4) == ("101C2026", "202612")
    assert krx_q.parse_contract_month("10137", 2026) == "202703"
    assert krx_q.parse_contract_month("101C6", 2026) == "202612"
    assert krx_m.parse_contract_month("105C26", 2026) == "202612"
    assert krx_q.parse_contract_month("101C2026", 2026) == "202612"
    assert krx_q.parse_contract_month("10132027", 2026, symbol_root="101") == "202703"
    assert krx_q.parse_contract_month("101327", 2026, symbol_root="101") == "202703"
    assert krx_q.parse_contract_month("10137", 2026, symbol_root="101") == "202703"
    assert krx_q.parse_contract_month("10137", 2026, symbol_root="999") == "202703"
    assert krx_m.parse_contract_month("105327", 2026, year_digits=2) == "202703"
    with pytest.raises(ValueError, match="Unsupported year_digits"):
        krx_q.parse_contract_month("10137", 2026, year_digits=3)
    with pytest.raises(ValueError, match="does not match year_digits"):
        krx_q.parse_contract_month("101327", 2026, symbol_root="101", year_digits=1)
    with pytest.raises(ValueError, match="Invalid KRX futures suffix"):
        krx_q.parse_contract_month("101BAD", 2026, symbol_root="101")
    with pytest.raises(ValueError, match="Invalid 2-digit"):
        krx_q.parse_contract_month("10137", 2026, year_digits=2)
    with pytest.raises(ValueError, match="Invalid 4-digit"):
        krx_q.parse_contract_month("101327", 2026, year_digits=4)
    with pytest.raises(ValueError, match="Invalid KRX futures"):
        krx_q.parse_contract_month("BAD", 2026)

    assert cme_nq_spec().price_group == "CME_NDX"
    assert cme_mnq_spec().price_group == "CME_NDX"
    assert krx_kospi200_spec().price_group == "KRX_K200"
    assert krx_mini_kospi200_spec().price_group == "KRX_K200"
    assert krx_stock_future_spec("005930F").symbol_root == "005930F"
