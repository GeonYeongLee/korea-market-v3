"""Lazy PEP 562 compatibility package for `v4` (eliminates eager legacy imports on `v4.core` use)."""
from __future__ import annotations

import importlib
from typing import Any, Dict, Tuple

_EXPORTS: Dict[str, Tuple[str, str]] = {
    "ExecutionCallback": ("v4.interfaces", "ExecutionCallback"),
    "IBrokerPort": ("v4.interfaces", "IBrokerPort"),
    "IClock": ("v4.interfaces", "IClock"),
    "IConditionSearchPort": ("v4.interfaces", "IConditionSearchPort"),
    "IEntryComponent": ("v4.interfaces", "IEntryComponent"),
    "IExitComponent": ("v4.interfaces", "IExitComponent"),
    "IMarketDataPort": ("v4.interfaces", "IMarketDataPort"),
    "IRealtimeFeedPort": ("v4.interfaces", "IRealtimeFeedPort"),
    "IRiskGuard": ("v4.interfaces", "IRiskGuard"),
    "IScannerComponent": ("v4.interfaces", "IScannerComponent"),
    "BarCloseEvent": ("v4.models", "BarCloseEvent"),
    "ConditionCandidate": ("v4.models", "ConditionCandidate"),
    "ExecutionMode": ("v4.models", "ExecutionMode"),
    "IntradaySnapshot": ("v4.models", "IntradaySnapshot"),
    "MarketDivision": ("v4.models", "MarketDivision"),
    "MinuteBar": ("v4.models", "MinuteBar"),
    "MinutePulseEvent": ("v4.models", "MinutePulseEvent"),
    "SessionSchedule": ("v4.models", "SessionSchedule"),
    "SymbolFeatures": ("v4.models", "SymbolFeatures"),
    "TickEvent": ("v4.models", "TickEvent"),
    "WsTrId": ("v4.models", "WsTrId"),
    "MarketEvent": ("v4.models", "MarketEvent"),
    "AccountBalance": ("v4.models", "AccountBalance"),
    "EntrySignal": ("v4.models", "EntrySignal"),
    "ExitSignal": ("v4.models", "ExitSignal"),
    "OrderEvent": ("v4.models", "OrderEvent"),
    "OrderRequest": ("v4.models", "OrderRequest"),
    "OrderSide": ("v4.models", "OrderSide"),
    "OrderStatus": ("v4.models", "OrderStatus"),
    "OrderType": ("v4.models", "OrderType"),
    "Position": ("v4.models", "Position"),
    "TradeRecord": ("v4.models", "TradeRecord"),
}

__all__ = list(_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    if name in _EXPORTS:
        mod_name, attr_name = _EXPORTS[name]
        return getattr(importlib.import_module(mod_name), attr_name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
