"""Unit tests for v4/core/assets.py (100% line + branch coverage)."""
from __future__ import annotations

import pytest

from v4.core.assets import (
    AssetClass,
    Currency,
    FuturesContractSpec,
    InstrumentSpec,
    RoundingMode,
    cme_nq_contract_spec,
    krx_kospi200_contract_spec,
    krx_stock_future_contract_spec,
)


def test_enums_and_valid_instrument_spec() -> None:
    assert {e.value for e in AssetClass} == {"KR_EQUITY", "US_EQUITY", "KR_FUTURE", "US_FUTURE"}
    assert {c.value for c in Currency} == {"KRW", "USD"}
    assert {m.value for m in RoundingMode} == {"PASSIVE", "ADVERSE", "NEAREST"}

    spec = InstrumentSpec(
        symbol_root="NQ",
        asset_class=AssetClass.US_FUTURE,
        currency=Currency.USD,
        exchange="CME",
        tick_size=0.25,
        point_value=20.0,
        commission_per_side=2.05,
        initial_margin=20_000.0,
        price_group="CME_NDX",
    )
    assert spec.price_group == "CME_NDX"


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(symbol_root="  ", exchange="CME", tick_size=0.25),
        dict(symbol_root="NQ", exchange="", tick_size=0.25),
        dict(symbol_root="NQ", exchange="CME", tick_size=0.0),
        dict(symbol_root="NQ", exchange="CME", tick_size=float("nan")),
        dict(symbol_root="NQ", exchange="CME", tick_size=0.25, point_value=0.0),
        dict(symbol_root="NQ", exchange="CME", tick_size=0.25, commission_per_side=-1.0),
        dict(symbol_root="NQ", exchange="CME", tick_size=0.25, initial_margin=-1.0),
        dict(symbol_root="NQ", exchange="CME", tick_size=0.25, min_qty=0),
        dict(symbol_root="NQ", exchange="CME", tick_size=0.25, qty_step=0),
    ],
)
def test_instrument_spec_invalid_values(kwargs: dict) -> None:
    params = dict(asset_class=AssetClass.US_FUTURE, currency=Currency.USD)
    params.update(kwargs)
    with pytest.raises(ValueError):
        InstrumentSpec(**params)


def test_futures_contract_specs() -> None:
    nq = cme_nq_contract_spec()
    assert nq.primary_root == "NQ" and nq.micro_root == "MNQ"
    assert nq.primary_multiplier == 20.0 and nq.micro_multiplier == 2.0
    krx = krx_kospi200_contract_spec()
    assert krx.primary_root == "101" and krx.micro_root == "105"
    assert krx.tick_size == 0.05
    stock = krx_stock_future_contract_spec("005930")
    assert stock.primary_root == "005930" and stock.micro_root is None
    assert stock.micro_multiplier == 0.0


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(primary_root="  "),
        dict(tick_size=0.0),
        dict(tick_size=float("nan")),
        dict(primary_multiplier=0.0),
        dict(micro_multiplier=-1.0),
    ],
)
def test_futures_contract_spec_invalid(kwargs: dict) -> None:
    with pytest.raises(ValueError):
        FuturesContractSpec(**kwargs)
