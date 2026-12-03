"""
NQ / MNQ Futures Quantitative Trading Package (v4).
Strictly causal multi-engine relay ("NQ Quad-Alpha V1") aligned with Korea Market v4 standards.
"""
from v4.nq.models import (
    NqContractAllocation,
    NqEngineConfig,
    NqPerformanceSummary,
    NqQuadConfig,
    NqTrade,
    allocate_nq_mnq_contracts,
    compute_calendar_sharpe,
    compute_monte_carlo,
    round_cme_tick,
)

__all__ = [
    "NqContractAllocation",
    "NqEngineConfig",
    "NqPerformanceSummary",
    "NqQuadConfig",
    "NqTrade",
    "allocate_nq_mnq_contracts",
    "compute_calendar_sharpe",
    "compute_monte_carlo",
    "round_cme_tick",
]
