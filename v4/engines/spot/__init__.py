"""Spot Domain Engine Package (`v4/engines/spot/`)."""
from __future__ import annotations

from v4.engines.spot.composite import CompositeSpotStrategy, make_ref_bar_dict
from v4.engines.spot.coordinator import ScopedBrokerAdapter, SpotPortfolioCoordinator
from v4.engines.spot.order_executor import SpotOrderExecutor
from v4.engines.spot.runner import SpotTradingRunner

__all__ = [
    "CompositeSpotStrategy",
    "ScopedBrokerAdapter",
    "SpotOrderExecutor",
    "SpotPortfolioCoordinator",
    "SpotTradingRunner",
    "make_ref_bar_dict",
]
