"""Pure Core Port Interfaces Barrel."""
from __future__ import annotations

from core.ports.audit import IAuditSink, NullAuditSink
from core.ports.broker import BrokerCapabilities, ExecutionCallback, IBrokerPort
from core.ports.clock import IClock
from core.ports.feed import (
    IConditionSearchPort,
    IContractRollableFeed,
    IMarketDataPort,
    IRealtimeFeedPort,
    IScreenerPort,
)
from core.ports.plugin import (
    EngineDescriptor,
    EngineRunSummary,
    ITradingEnginePlugin,
    MarketKind,
)
from core.ports.risk import DailyRiskGuard, IRiskGuard
from core.ports.store import IDailyStateStore, IPositionStore
from core.ports.strategy import (
    DiscoveryMode,
    IEntryComponent,
    IExitComponent,
    IFuturesFeatureTracker,
    IFuturesSizer,
    IFuturesStrategy,
    IScannerComponent,
    ISpotStrategy,
    IVectorizedFuturesStrategy,
    SpotStrategyBlueprint,
)

__all__ = [
    "BrokerCapabilities",
    "DailyRiskGuard",
    "DiscoveryMode",
    "EngineDescriptor",
    "EngineRunSummary",
    "ExecutionCallback",
    "IAuditSink",
    "IBrokerPort",
    "IClock",
    "IConditionSearchPort",
    "IContractRollableFeed",
    "IDailyStateStore",
    "IEntryComponent",
    "IExitComponent",
    "IFuturesFeatureTracker",
    "IFuturesSizer",
    "IFuturesStrategy",
    "IMarketDataPort",
    "IPositionStore",
    "IRealtimeFeedPort",
    "IRiskGuard",
    "IScannerComponent",
    "IScreenerPort",
    "ISpotStrategy",
    "ITradingEnginePlugin",
    "IVectorizedFuturesStrategy",
    "MarketKind",
    "NullAuditSink",
    "SpotStrategyBlueprint",
]
