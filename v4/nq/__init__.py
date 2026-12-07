"""
NQ / MNQ Futures Quantitative Trading Package (v4).
Strictly causal multi-engine relay ("NQ Quad-Alpha V1") aligned with Korea Market v4 standards.
"""
from v4.nq.models import (
    FuturesContractSpec,
    NqContractAllocation,
    NqEngineConfig,
    NqPerformanceSummary,
    NqQuadConfig,
    NqTrade,
    allocate_futures_contracts,
    allocate_nq_mnq_contracts,
    cme_nq_spec,
    compute_calendar_sharpe,
    compute_monte_carlo,
    krx_kospi200_spec,
    krx_stock_future_spec,
    round_cme_tick,
    round_futures_tick,
)
from v4.nq.ports import IFuturesFeatureTracker, IFuturesStrategy

__all__ = [
    "FuturesContractSpec",
    "IFuturesFeatureTracker",
    "IFuturesStrategy",
    "NqContractAllocation",
    "NqEngineConfig",
    "NqPerformanceSummary",
    "NqQuadConfig",
    "NqTrade",
    "allocate_futures_contracts",
    "allocate_nq_mnq_contracts",
    "cme_nq_spec",
    "compute_calendar_sharpe",
    "compute_monte_carlo",
    "krx_kospi200_spec",
    "krx_stock_future_spec",
    "round_cme_tick",
    "round_futures_tick",
]
