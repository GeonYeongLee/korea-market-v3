"""Futures backtest result models and metrics (engine-local, no I/O ports)."""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np
import pandas as pd

from v4.core.assets import (
    MNQ_COMM_SIDE,
    MNQ_POINT_VALUE,
    NQ_COMM_SIDE,
    NQ_POINT_VALUE,
    FuturesContractSpec,
    RoundingMode,
)
from v4.core.rules.cme_futures import FixedTickFuturesMarketRules

CME_TICK_SIZE = 0.25
NQ_MARGIN = 20_000.0
MNQ_MARGIN = 2_000.0
_RULES = FixedTickFuturesMarketRules()


def round_futures_tick(price: float, tick_size: float = CME_TICK_SIZE, side: str = "BUY", round_mode: str | None = None) -> float:
    if price <= 0.0 or math.isnan(price) or tick_size <= 0.0:
        return 0.0
    rules = _RULES if tick_size == CME_TICK_SIZE else FixedTickFuturesMarketRules(tick_size_val=float(tick_size))
    mode = RoundingMode.ADVERSE if round_mode is None else RoundingMode(round_mode.upper())
    return rules.round_price(float(price), side=side, mode=mode)


def round_cme_tick(price: float, side: str = "BUY", round_mode: str | None = None) -> float:
    return round_futures_tick(price, tick_size=CME_TICK_SIZE, side=side, round_mode=round_mode)


@dataclass(frozen=True, slots=True)
class NqContractAllocation:
    nq_contracts: int
    mnq_contracts: int
    total_mnq_equiv: int
    effective_point_value: float
    roundtrip_commission: float
    initial_margin_required: float


def allocate_nq_mnq_contracts(
    risk_usd: float, sl_distance_pts: float, max_mnq_equiv: int = 15,
    min_mnq_equiv: int = 2, mnq_only: bool = False,
) -> NqContractAllocation:
    if sl_distance_pts <= 0.0 or math.isnan(sl_distance_pts):
        mnq_tot = min_mnq_equiv
    else:
        sl_per_mnq = (sl_distance_pts + 0.50) * MNQ_POINT_VALUE + (MNQ_COMM_SIDE * 2.0)
        mnq_tot = int(np.clip(round(risk_usd / sl_per_mnq), min_mnq_equiv, max_mnq_equiv))
    if mnq_only or mnq_tot < 10:
        nq_c, mnq_c = 0, mnq_tot
    else:
        nq_c = mnq_tot // 10
        mnq_c = mnq_tot - nq_c * 10
    eff_pv = nq_c * NQ_POINT_VALUE + mnq_c * MNQ_POINT_VALUE
    rt_comm = nq_c * (NQ_COMM_SIDE * 2.0) + mnq_c * (MNQ_COMM_SIDE * 2.0)
    margin_req = nq_c * NQ_MARGIN + mnq_c * MNQ_MARGIN
    return NqContractAllocation(nq_c, mnq_c, mnq_tot, eff_pv, round(rt_comm, 2), margin_req)



def allocate_futures_contracts(
    spec: FuturesContractSpec, risk_budget: float, sl_distance_pts: float,
    *, max_equiv: int = 15, min_equiv: int = 1, micro_only: bool = False,
) -> NqContractAllocation:
    if (
        spec.primary_root == "NQ" and spec.micro_root == "MNQ"
        and spec.primary_multiplier == NQ_POINT_VALUE and spec.micro_multiplier == MNQ_POINT_VALUE
    ):
        return allocate_nq_mnq_contracts(risk_budget, sl_distance_pts, max_mnq_equiv=max_equiv, min_mnq_equiv=min_equiv, mnq_only=micro_only)
    if spec.micro_root is None or spec.micro_multiplier <= 0.0:
        if sl_distance_pts <= 0.0 or math.isnan(sl_distance_pts):
            qty = min_equiv
        else:
            sl_per_unit = (sl_distance_pts + 2.0 * spec.tick_size) * spec.primary_multiplier + (spec.primary_commission_side * 2.0)
            qty = int(np.clip(round(risk_budget / max(sl_per_unit, 1e-9)), min_equiv, max_equiv))
        return NqContractAllocation(qty, 0, qty, qty * spec.primary_multiplier, round(qty * spec.primary_commission_side * 2.0, 2), qty * spec.primary_margin)
    ratio = max(1, int(round(spec.primary_multiplier / spec.micro_multiplier)))
    if sl_distance_pts <= 0.0 or math.isnan(sl_distance_pts):
        micro_tot = min_equiv
    else:
        sl_per_micro = (sl_distance_pts + 2.0 * spec.tick_size) * spec.micro_multiplier + (spec.micro_commission_side * 2.0)
        micro_tot = int(np.clip(round(risk_budget / max(sl_per_micro, 1e-9)), min_equiv, max_equiv))
    if micro_only or micro_tot < ratio:
        prim_c, micro_c = 0, micro_tot
    else:
        prim_c = micro_tot // ratio
        micro_c = micro_tot - prim_c * ratio
    eff_pv = prim_c * spec.primary_multiplier + micro_c * spec.micro_multiplier
    rt_comm = prim_c * (spec.primary_commission_side * 2.0) + micro_c * (spec.micro_commission_side * 2.0)
    margin_req = prim_c * spec.primary_margin + micro_c * spec.micro_margin
    return NqContractAllocation(prim_c, micro_c, micro_tot, eff_pv, round(rt_comm, 2), margin_req)


@dataclass(slots=True)
class NqTrade:
    trade_id: int
    engine: str
    cme_date: str
    entry_dt: datetime
    exit_dt: datetime
    direction: int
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
    yearly_pnl: dict[int, float] = field(default_factory=dict)
    engine_stats: dict[str, dict[str, float]] = field(default_factory=dict)
    trades: list[NqTrade] = field(default_factory=list)
    daily_pnl_series: pd.Series | None = None


def compute_calendar_sharpe(daily_pnl: pd.Series, start_date: str, end_date: str) -> tuple[float, float, pd.Series]:
    bdays = pd.date_range(start_date, end_date, freq="B").strftime("%Y-%m-%d")
    cal_s = pd.Series(0.0, index=bdays)
    for k, v in daily_pnl.items():
        if k in cal_s.index:
            cal_s[k] = float(v)
    cal_sh = float((cal_s.mean() / cal_s.std()) * np.sqrt(252.0)) if cal_s.std() > 0 else 0.0
    act_sh = float((daily_pnl.mean() / daily_pnl.std()) * np.sqrt(252.0)) if len(daily_pnl) > 1 and daily_pnl.std() > 0 else 0.0
    return cal_sh, act_sh, cal_s


def compute_monte_carlo(pnls: np.ndarray, initial_capital: float = 50_000.0, trials: int = 10_000, seed: int = 42) -> dict[str, float]:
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
