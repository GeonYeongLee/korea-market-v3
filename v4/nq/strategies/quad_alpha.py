"""
NQ Quad-Alpha V1 Strategy Orchestrator.
Combines E1_ORB, E2_RSI_PB, E3_MOC, and E4_ON under a strict single-position-at-a-time relay.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Sequence

from v4.nq.data_loader import BarFeatureSnapshot
from v4.nq.models import NqQuadConfig
from v4.nq.ports import IFuturesStrategy
from v4.nq.strategies.am_orb import AmOrbEngine
from v4.nq.strategies.base import EngineSignal, INqEngine
from v4.nq.strategies.moc_momentum import MocMomentumEngine
from v4.nq.strategies.overnight_drift import OvernightDriftEngine
from v4.nq.strategies.trend_pullback import TrendPullbackRsiEngine


class NqQuadAlphaStrategy(IFuturesStrategy):
    """Assembles modular futures sub-engines with strict daily count, cooldown, and circuit breaker."""

    def __init__(
        self,
        config: Optional[NqQuadConfig] = None,
        engines: Optional[Sequence[INqEngine]] = None,
        name: str = "nq_quad_alpha_v1",
    ) -> None:
        self.cfg = config or NqQuadConfig()
        self.name = str(name)
        self.e1 = AmOrbEngine(
            risk_usd=self.cfg.e1.risk_usd,
            max_daily_trades=self.cfg.e1.max_daily_trades,
            max_mnq_equiv=self.cfg.e1.max_mnq_equiv,
        )
        self.e1.enabled = bool(self.cfg.e1.enabled)
        self.e2 = TrendPullbackRsiEngine(
            risk_usd=self.cfg.e2.risk_usd,
            max_daily_trades=self.cfg.e2.max_daily_trades,
            max_mnq_equiv=self.cfg.e2.max_mnq_equiv,
        )
        self.e2.enabled = bool(self.cfg.e2.enabled)
        self.e3 = MocMomentumEngine(
            risk_usd=self.cfg.e3.risk_usd,
            max_daily_trades=self.cfg.e3.max_daily_trades,
            max_mnq_equiv=self.cfg.e3.max_mnq_equiv,
            variant=self.cfg.moc_variant,
        )
        self.e3.enabled = bool(self.cfg.e3.enabled)
        self.e4 = OvernightDriftEngine(
            risk_usd=self.cfg.e4.risk_usd,
            max_daily_trades=self.cfg.e4.max_daily_trades,
            max_mnq_equiv=self.cfg.e4.max_mnq_equiv,
        )
        self.e4.enabled = bool(self.cfg.e4.enabled)
        self._engines: List[INqEngine] = list(engines) if engines is not None else [self.e1, self.e2, self.e3, self.e4]

    @property
    def engines(self) -> List[INqEngine]:
        return list(self._engines)

    def evaluate_bar(
        self,
        snap: BarFeatureSnapshot,
        daily_counts: Dict[str, int],
        bars_since_exit: int,
        daily_pnl: float,
        has_open_position: bool,
    ) -> Optional[EngineSignal]:
        """Streaming point-in-time evaluation used by live runner & parity tests."""
        if has_open_position:
            return None
        if daily_pnl <= -self.cfg.daily_loss_limit_usd:
            return None

        for eng in self._engines:
            if not getattr(eng, "enabled", True):
                continue
            if daily_counts.get(eng.name, 0) >= getattr(eng, "max_daily_trades", 1):
                continue
            if getattr(eng, "requires_cooldown", False) and bars_since_exit < self.cfg.cooldown_bars:
                continue
            sig = eng.evaluate_bar(snap)
            if sig is not None:
                return sig

        return None
