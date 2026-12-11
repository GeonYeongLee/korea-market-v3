"""Sim Spot Adapters Package (`v4/adapters/sim/spot/__init__.py`)."""
from __future__ import annotations

from v4.adapters.sim.spot._dates import list_trading_dates, parse_date_arg, resolve_data_dir
from v4.adapters.sim.spot.broker import BacktestBrokerAdapter, SimSpotBrokerAdapter
from v4.adapters.sim.spot.clock import BacktestClock, SimClock
from v4.adapters.sim.spot.condition_emulator import (
    BacktestConditionSearchAdapter,
    SimSpotConditionSearchAdapter,
)
from v4.adapters.sim.spot.feed import BacktestRealtimeFeed, SimSpotRealtimeFeed
from v4.adapters.sim.spot.market_data import BacktestMarketDataAdapter, SimSpotMarketDataAdapter
from v4.adapters.sim.spot.packer import pack_trading_days
from v4.adapters.sim.spot.parquet_loader import CurrentDayStore, DayBarIndex
from v4.adapters.sim.spot.screener import BacktestScreenerAdapter, SimSpotScreenerAdapter

__all__ = [
    "BacktestBrokerAdapter",
    "BacktestClock",
    "BacktestConditionSearchAdapter",
    "BacktestMarketDataAdapter",
    "BacktestRealtimeFeed",
    "BacktestScreenerAdapter",
    "CurrentDayStore",
    "DayBarIndex",
    "SimClock",
    "SimSpotBrokerAdapter",
    "SimSpotConditionSearchAdapter",
    "SimSpotMarketDataAdapter",
    "SimSpotRealtimeFeed",
    "SimSpotScreenerAdapter",
    "list_trading_dates",
    "pack_trading_days",
    "parse_date_arg",
    "resolve_data_dir",
]
