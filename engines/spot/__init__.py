"""Spot Domain Engine Package (`v4/engines/spot/`)."""
from __future__ import annotations

from engines.spot.composite import CompositeSpotStrategy, make_ref_bar_dict
from engines.spot.coordinator import ScopedBrokerAdapter, SpotPortfolioCoordinator
from engines.spot.order_executor import SpotOrderExecutor
from engines.spot.runner import SpotTradingRunner

__all__ = [
    "CompositeSpotStrategy",
    "ScopedBrokerAdapter",
    "SpotOrderExecutor",
    "SpotPortfolioCoordinator",
    "SpotTradingRunner",
    "make_ref_bar_dict",
]
