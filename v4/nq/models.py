"""
Data models, CME tick rounding, discrete NQ/MNQ sizing, and statistical metrics for NQ v4.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

CME_TICK_SIZE = 0.25
NQ_POINT_VALUE = 20.0
MNQ_POINT_VALUE = 2.0
NQ_COMM_SIDE = 2.05
MNQ_COMM_SIDE = 0.62
NQ_MARGIN = 20_000.0
MNQ_MARGIN = 2_000.0


def round_cme_tick(price: float, side: str = "BUY", round_mode: Optional[str] = None) -> float:
    """Rounds price to CME 0.25pt tick. Default: BUY -> ceil (adverse), SELL -> floor (adverse)."""
    if price <= 0.0 or math.isnan(price):
        return 0.0
    mode = (round_mode or ("ceil" if side.upper() == "BUY" else "floor")).lower()
    units = price / CME_TICK_SIZE
    if mode == "ceil":
        snapped = math.ceil(units - 1e-9) * CME_TICK_SIZE
    elif mode == "floor":
        snapped = math.floor(units + 1e-9) * CME_TICK_SIZE
    else:
        snapped = round(units) * CME_TICK_SIZE
    return round(snapped, 4)


@dataclass(frozen=True, slots=True)
class NqContractAllocation:
    nq_contracts: int
    mnq_contracts: int
    total_mnq_equiv: int
    effective_point_value: float
    roundtrip_commission: float
    initial_margin_required: float


def allocate_nq_mnq_contracts(
    risk_usd: float,
    sl_distance_pts: float,
    max_mnq_equiv: int = 15,
    min_mnq_equiv: int = 2,
    mnq_only: bool = False,
) -> NqContractAllocation:
    """
    Translates USD stop-loss risk budget into discrete CME NQ + MNQ integer contracts.
    Accounts for 2-tick roundtrip baseline slippage ($1.00/MNQ) + MNQ RT commission ($1.24).
    """
    if sl_distance_pts <= 0.0 or math.isnan(sl_distance_pts):
        mnq_tot = min_mnq_equiv
    else:
        sl_per_mnq = (sl_distance_pts + 0.50) * MNQ_POINT_VALUE + (MNQ_COMM_SIDE * 2.0)
        mnq_tot = int(np.clip(round(risk_usd / sl_per_mnq), min_mnq_equiv, max_mnq_equiv))

    if mnq_only or mnq_tot < 10:
        nq_c = 0
        mnq_c = mnq_tot
    else:
        nq_c = mnq_tot // 10
        mnq_c = mnq_tot - nq_c * 10

    eff_pv = nq_c * NQ_POINT_VALUE + mnq_c * MNQ_POINT_VALUE
    rt_comm = nq_c * (NQ_COMM_SIDE * 2.0) + mnq_c * (MNQ_COMM_SIDE * 2.0)
    margin_req = nq_c * NQ_MARGIN + mnq_c * MNQ_MARGIN
    return NqContractAllocation(
        nq_contracts=nq_c,
        mnq_contracts=mnq_c,
        total_mnq_equiv=mnq_tot,
        effective_point_value=eff_pv,
        roundtrip_commission=round(rt_comm, 2),
        initial_margin_required=margin_req,
    )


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

    # Frozen Engine 1: AM ORB (09:45 - 11:15 ET)
    e1: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 900.0, 2, 15))
    # Frozen Engine 2: 5m Trend-Aligned RSI(2) Pullback (09:54 - 14:39 ET)
    e2: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 750.0, 2, 15))
    # Frozen Engine 3: Institutional 15:00 MOC Momentum (15:00 - 15:54 ET)
    e3: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 1250.0, 1, 15))
    # Frozen Engine 4: Mon-Thu Pre-Macro Overnight Drift (15:55 -> 08:25 ET)
    e4: NqEngineConfig = field(default_factory=lambda: NqEngineConfig(True, 1250.0, 1, 12))

    @classmethod
    def from_profile(
        cls,
        profile: str = "dual_core",
        risk_scale: float = 1.0,
        **kwargs,
    ) -> "NqQuadConfig":
        """
        Builds config for either:
        - 'dual_core': 17-year structural survivors (E1_ORB $1,100 + E4_ON $1,250, zero retuning)
        - 'quad_alpha': Original 4-engine V1 (E1 $900 + E2 $750 + E3 $1,250 + E4 $1,250)
        """
        prof = str(profile).lower()
        scale = max(0.1, float(risk_scale))
        min_mnq = 1 if scale < 1.0 else 2
        daily_limit = float(kwargs.pop("daily_loss_limit_usd", round(2_200.0 * scale, 2)))
        if prof == "dual_core":
            return cls(
                profile="dual_core",
                risk_scale=scale,
                min_mnq_equiv=min_mnq,
                daily_loss_limit_usd=daily_limit,
                e1=NqEngineConfig(True, round(1100.0 * scale, 2), 2, 15),
                e2=NqEngineConfig(False, 0.0, 0, 15),
                e3=NqEngineConfig(False, 0.0, 0, 15),
                e4=NqEngineConfig(True, round(1250.0 * scale, 2), 1, 12),
                **kwargs,
            )
        if prof == "quad_alpha":
            return cls(
                profile="quad_alpha",
                risk_scale=scale,
                min_mnq_equiv=min_mnq,
                daily_loss_limit_usd=daily_limit,
                e1=NqEngineConfig(True, round(900.0 * scale, 2), 2, 15),
                e2=NqEngineConfig(True, round(750.0 * scale, 2), 2, 15),
                e3=NqEngineConfig(True, round(1250.0 * scale, 2), 1, 15),
                e4=NqEngineConfig(True, round(1250.0 * scale, 2), 1, 12),
                **kwargs,
            )
        raise ValueError(f"Unknown NQ profile: {profile}")


@dataclass(slots=True)
class NqTrade:
    trade_id: int
    engine: str
    cme_date: str
    entry_dt: datetime
    exit_dt: datetime
    direction: int          # +1 LONG, -1 SHORT
    nq_contracts: int
    mnq_contracts: int
    total_mnq_equiv: int
    entry_price: float
    exit_price: float
    sl_price: float
    tp_price: float
    points_pnl: float
    gross_pnl: float
    commission: float
    net_pnl: float
    r_multiple: float
    hold_bars: int
    exit_reason: str


@dataclass(slots=True)
class NqPerformanceSummary:
    execution_mode: str
    total_trades: int
    winning_trades: int
    losing_trades: int
    win_rate: float
    profit_factor: float
    total_gross_pnl: float
    total_net_pnl: float
    max_drawdown_usd: float
    max_drawdown_pct: float
    calendar_sharpe: float
    active_sharpe: float
    avg_trade_pnl: float
    avg_r: float
    ambiguous_bars: int
    yearly_pnl: Dict[int, float] = field(default_factory=dict)
    engine_stats: Dict[str, Dict[str, float]] = field(default_factory=dict)
    trades: List[NqTrade] = field(default_factory=list)
    daily_pnl_series: Optional[pd.Series] = None


def compute_calendar_sharpe(
    daily_pnl: pd.Series, start_date: str, end_date: str
) -> Tuple[float, float, pd.Series]:
    """Computes True Calendar Daily Sharpe (across all business days) and Active-Day Sharpe."""
    bdays = pd.date_range(start_date, end_date, freq="B").strftime("%Y-%m-%d")
    cal_s = pd.Series(0.0, index=bdays)
    for k, v in daily_pnl.items():
        if k in cal_s.index:
            cal_s[k] = float(v)
    cal_sh = float((cal_s.mean() / cal_s.std()) * np.sqrt(252.0)) if cal_s.std() > 0 else 0.0
    act_sh = float((daily_pnl.mean() / daily_pnl.std()) * np.sqrt(252.0)) if len(daily_pnl) > 1 and daily_pnl.std() > 0 else 0.0
    return cal_sh, act_sh, cal_s


def compute_monte_carlo(
    pnls: np.ndarray, initial_capital: float = 50_000.0, trials: int = 10_000, seed: int = 42
) -> Dict[str, float]:
    """10,000-trial bootstrap simulation estimating drawdown quantiles and ruin probability."""
    if len(pnls) == 0:
        return {"p50_mdd": 0.0, "p95_mdd": 0.0, "p99_mdd": 0.0, "ruin_prob_pct": 0.0}
    rng = np.random.default_rng(seed)
    n = len(pnls)
    mdds = np.empty(trials, dtype=np.float64)
    ruins = 0
    batch = 500
    for start in range(0, trials, batch):
        cur = min(batch, trials - start)
        idx = rng.integers(0, n, size=(cur, n))
        sampled = pnls[idx]
        cum = np.cumsum(sampled, axis=1)
        peaks = np.maximum.accumulate(np.maximum(0.0, cum), axis=1)
        dd = np.min(cum - peaks, axis=1)
        mdds[start:start + cur] = dd
        ruins += int(np.sum((initial_capital + np.min(cum, axis=1)) <= 0.0))
    return {
        "p50_mdd": float(np.percentile(mdds, 50)),
        "p95_mdd": float(np.percentile(mdds, 5)),
        "p99_mdd": float(np.percentile(mdds, 1)),
        "ruin_prob_pct": float((ruins / trials) * 100.0),
    }
