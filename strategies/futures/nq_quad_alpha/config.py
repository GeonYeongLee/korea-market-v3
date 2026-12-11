"""NQ Quad-Alpha strategy configuration (pure, no I/O)."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(slots=True)
class NqEngineConfig:
    enabled: bool = True
    risk_usd: float = 1000.0
    max_daily_trades: int = 1
    max_mnq_equiv: int = 15


@dataclass(slots=True)
class NqQuadConfig:
    """Frozen configuration for NQ Quad-Alpha V1 (`dual_core` or `quad_alpha` profile)."""
    initial_capital: float = 50_000.0
    daily_loss_limit_usd: float = 2_200.0
    cooldown_bars: int = 15
    mnq_only: bool = False
    moc_variant: str = "open_and_1430"  # 'open_and_1430' | 'open_1500'
    slippage_mult: float = 1.0
    min_mnq_equiv: int = 2
    profile: str = "quad_alpha"
    risk_scale: float = 1.0

    e1: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 900.0, 2, 15))
    e2: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 750.0, 2, 15))
    e3: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 1250.0, 1, 15))
    e4: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 1250.0, 1, 12))

    @classmethod
    def from_profile(cls, profile: str = "dual_core", risk_scale: float = 1.0, **kwargs) -> NqQuadConfig:
        prof = str(profile).lower()
        scale = max(0.1, float(risk_scale))
        min_mnq = 1 if scale < 1.0 else 2
        daily_limit = float(kwargs.pop("daily_loss_limit_usd", round(2_200.0 * scale, 2)))
        if prof == "dual_core":
            return cls(profile="dual_core", risk_scale=scale, min_mnq_equiv=min_mnq,
                       daily_loss_limit_usd=daily_limit,
                       e1=NqEngineConfig(True, round(1100.0 * scale, 2), 2, 15),
                       e2=NqEngineConfig(False, 0.0, 0, 15),
                       e3=NqEngineConfig(False, 0.0, 0, 15),
                       e4=NqEngineConfig(True, round(1250.0 * scale, 2), 1, 12), **kwargs)
        if prof == "quad_alpha":
            return cls(profile="quad_alpha", risk_scale=scale, min_mnq_equiv=min_mnq,
                       daily_loss_limit_usd=daily_limit,
                       e1=NqEngineConfig(True, round(900.0 * scale, 2), 2, 15),
                       e2=NqEngineConfig(True, round(750.0 * scale, 2), 2, 15),
                       e3=NqEngineConfig(True, round(1250.0 * scale, 2), 1, 15),
                       e4=NqEngineConfig(True, round(1250.0 * scale, 2), 1, 12), **kwargs)
        raise ValueError(f"Unknown NQ profile: {profile}")
