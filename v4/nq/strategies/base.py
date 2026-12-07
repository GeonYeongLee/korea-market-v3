"""
Base contract & signal model for modular NQ Quad-Alpha strategy components.
Every engine provides both `evaluate_vectorized` and `evaluate_bar` with 100% parity.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Optional, Tuple

import numpy as np
import pandas as pd

from v4.nq.data_loader import BarFeatureSnapshot


@dataclass(frozen=True, slots=True)
class EngineSignal:
    engine: str
    direction: int           # +1 LONG, -1 SHORT
    sl_dist: float
    tp_dist: float
    max_hold: int
    eod_time: str            # HH:MM ET cutoff (or next-session exit time if allow_overnight)
    allow_overnight: bool
    decay_start: Optional[int]
    decay_floor: float
    risk_usd: float
    max_mnq_equiv: int


class INqEngine(ABC):
    name: str = "base_nq_engine"
    enabled: bool = True
    requires_cooldown: bool = False
    max_daily_trades: int = 1

    @abstractmethod
    def evaluate_vectorized(self, df: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray]:
        """Returns `(sig_long, sig_short)` boolean arrays across feature DataFrame."""

    @abstractmethod
    def evaluate_bar(self, snap: BarFeatureSnapshot) -> Optional[EngineSignal]:
        """Evaluates a single point-in-time `BarFeatureSnapshot` with zero lookahead."""

    @abstractmethod
    def build_params_for_bar(self, snap: BarFeatureSnapshot, direction: int) -> EngineSignal:
        """Constructs SL/TP/risk/exit parameters from causal `snap` at entry."""
