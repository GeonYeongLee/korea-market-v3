"""NQ Quad-Alpha futures strategy (pure features + sub-engines)."""
from v4.strategies.futures.nq_quad_alpha.base import EngineSignal, INqEngine
from v4.strategies.futures.nq_quad_alpha.config import NqEngineConfig, NqQuadConfig
from v4.strategies.futures.nq_quad_alpha.features import (
    BarFeatureSnapshot,
    CausalFeatureTracker,
    compute_causal_features,
)
from v4.strategies.futures.nq_quad_alpha.quad_alpha import NqQuadAlphaStrategy, build_nq_quad_alpha

__all__ = [
    "BarFeatureSnapshot",
    "CausalFeatureTracker",
    "EngineSignal",
    "INqEngine",
    "NqEngineConfig",
    "NqQuadAlphaStrategy",
    "NqQuadConfig",
    "build_nq_quad_alpha",
    "compute_causal_features",
]
