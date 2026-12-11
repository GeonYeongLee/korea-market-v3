"""Pure Core Port Interfaces Barrel."""
from __future__ import annotations

from v4.core.ports.audit import IAuditSink, NullAuditSink
from v4.core.ports.broker import BrokerCapabilities, ExecutionCallback, IBrokerPort
from v4.core.ports.clock import IClock
from v4.core.ports.feed import (
    IConditionSearchPort,
    IContractRollableFeed,
    IMarketDataPort,
    IRealtimeFeedPort,
    IScreenerPort,
)
from v4.core.ports.plugin import (
    EngineDescriptor,
    EngineRunSummary,
    ITradingEnginePlugin,
    MarketKind,
)
from v4.core.ports.risk import DailyRiskGuard, IRiskGuard
from v4.core.ports.store import IDailyStateStore, IPositionStore
from v4.core.ports.strategy import (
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
