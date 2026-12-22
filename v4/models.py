"""
Unified Data Models Barrel for Korea Market v4.
Re-exports all slotted market, event, order, signal, and position models.
"""

from __future__ import annotations

from typing import Union

from v4.market_models import (
    LATE_OPEN_CALENDAR,
    OPEN_BLOCKED_BAR_SOURCES,
    BarCloseEvent,
    ConditionCandidate,
    ExecutionMode,
    IntradaySnapshot,
    MarketDivision,
    MinuteBar,
    MinutePulseEvent,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
    WsTrId,
    build_screener_candidate,
    shift_from_0900,
)
from v4.order_models import (
    BALANCE_REJECTION_TERMS,
    AccountBalance,
    EntrySignal,
    ExitSignal,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    TradeRecord,
    is_balance_rejection,
)

# Canonical stream_events() yield type (OrderEvent is emitted solely via IBrokerPort).
MarketEvent = Union[MinutePulseEvent, TickEvent, BarCloseEvent]

__all__ = [
    "BALANCE_REJECTION_TERMS",
    "LATE_OPEN_CALENDAR",
    "OPEN_BLOCKED_BAR_SOURCES",
    "AccountBalance",
    "BarCloseEvent",
    "ConditionCandidate",
    "EntrySignal",
    "ExecutionMode",
    "ExitSignal",
    "IntradaySnapshot",
    "MarketDivision",
    "MarketEvent",
    "MinuteBar",
    "MinutePulseEvent",
    "OrderEvent",
    "OrderRequest",
    "OrderSide",
    "OrderStatus",
    "OrderType",
    "Position",
    "ScreenerCandidate",
    "SessionSchedule",
    "SymbolFeatures",
    "TickEvent",
    "TradeRecord",
    "WsTrId",
    "build_screener_candidate",
    "is_balance_rejection",
    "shift_from_0900",
]
