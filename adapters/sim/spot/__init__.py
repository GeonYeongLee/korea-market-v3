"""Sim Spot Adapters Package (`v4/adapters/sim/spot/__init__.py`)."""
from __future__ import annotations

from adapters.sim.spot._dates import list_trading_dates, parse_date_arg, resolve_data_dir
from adapters.sim.spot.broker import BacktestBrokerAdapter, SimSpotBrokerAdapter
from adapters.sim.spot.clock import BacktestClock, SimClock
from adapters.sim.spot.condition_emulator import (
    BacktestConditionSearchAdapter,
    SimSpotConditionSearchAdapter,
)
from adapters.sim.spot.feed import BacktestRealtimeFeed, SimSpotRealtimeFeed
from adapters.sim.spot.market_data import BacktestMarketDataAdapter, SimSpotMarketDataAdapter
from adapters.sim.spot.packer import pack_trading_days
from adapters.sim.spot.parquet_loader import CurrentDayStore, DayBarIndex
from adapters.sim.spot.screener import BacktestScreenerAdapter, SimSpotScreenerAdapter
from adapters.sim.spot.tick_synthesizer import DEFAULT_MAX_TICKS_PER_BAR, synthesize_ticks, tick_price_path

__all__ = [
    "DEFAULT_MAX_TICKS_PER_BAR",
    "synthesize_ticks",
    "tick_price_path",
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
