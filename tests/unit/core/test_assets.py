"""Unit tests for v4/core/assets.py (100% line + branch coverage)."""
from __future__ import annotations

import pytest

from v4.core.assets import AssetClass, Currency, InstrumentSpec, RoundingMode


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
