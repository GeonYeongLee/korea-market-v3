"""Kr Anchor Overnight Spot Strategy Blueprint & Registry Registration."""
from __future__ import annotations

from typing import Any, Optional

from v4.core.models import ExecutionMode
from v4.core.ports import DiscoveryMode, SpotStrategyBlueprint
from v4.core.registry import StrategyRegistry
from v4.core.rules import KrxEquityMarketRules
from v4.strategies.spot.kr_anchor_overnight.entry import AnchorCloseEntry
from v4.strategies.spot.kr_anchor_overnight.exit import AnchorOvernightExit
from v4.strategies.spot.kr_anchor_overnight.scanner import (
    AnchorOvernightScanner,
    compute_score_alpha1,
    compute_score_leader,
)


def build_kr_anchor_overnight_blueprint(
    *,
    execution_mode: ExecutionMode = "pessimistic",
    capital: float = 10_000_000.0,
    slots: Optional[int] = None,
    **_: Any,
) -> SpotStrategyBlueprint:
    base_slots = int(slots) if slots is not None else 2
    return SpotStrategyBlueprint(
        strategy_id="anchor_overnight",
        name="Composite_anchor_overnight_v4",
        discovery_mode=DiscoveryMode.SCREENER,
        scanner=AnchorOvernightScanner(
            max_universe_size=base_slots,
            min_turnover_krw=50_000_000_000.0,
            min_ratio_60d=0.98,
            execution_mode=execution_mode,
        ),
        entry=AnchorCloseEntry(collar_cap_pct=0.010, single_slot_allocation_pct=0.80),
        exit_policy=AnchorOvernightExit(nxt_tp_pct=0.070, execution_mode=execution_mode),
        market_rules=KrxEquityMarketRules(),
        total_capital=float(capital),
        max_daily_positions=base_slots,
        base_slots=base_slots,
        dynamic_slots=False,
        execution_mode=execution_mode,
        allow_overnight=True,
        enable_premarket=True,
    )


StrategyRegistry.register("kr_anchor_overnight", build_kr_anchor_overnight_blueprint)
StrategyRegistry.register("anchor_overnight", build_kr_anchor_overnight_blueprint)

__all__ = [
    "AnchorCloseEntry",
    "AnchorOvernightExit",
    "AnchorOvernightScanner",
    "build_kr_anchor_overnight_blueprint",
    "compute_score_alpha1",
    "compute_score_leader",
]
