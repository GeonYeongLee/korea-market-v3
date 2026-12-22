"""
Unified Strategy Factory for Korea Market v4.
Builds the active Anchor Overnight strategy.
"""

from __future__ import annotations

import argparse

from v4.market_rules import KrxEquityMarketRules
from v4.models import ExecutionMode
from v4.strategy.anchor_entry import AnchorCloseEntryV4
from v4.strategy.anchor_exit import AnchorOvernightExitV4
from v4.strategy.anchor_scanner import AnchorOvernightScannerV4
from v4.strategy.composite import CompositeStrategyV4

STRATEGY_PROFILES = ("anchor_overnight",)


def resolve_strategy_name(args: argparse.Namespace) -> str:
    profile = getattr(args, "strategy", None)
    if profile is None:
        # Guard older programmatic callers from silently selecting a new live strategy.
        components = [getattr(args, key, None) for key in ("scanner", "entry", "exit")]
        if any(component not in (None, "anchor_overnight") for component in components):
            raise ValueError("Unsupported strategy components. Select a profile with --strategy.")
        return "anchor_overnight"
    if profile not in STRATEGY_PROFILES:
        raise ValueError(f"Unknown strategy profile: {profile!r}")
    return profile


def build_anchor_overnight_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
) -> CompositeStrategyV4:
    base_slots = 2
    hold_minutes = getattr(args, "anchor_hold_minutes", None)
    deep_gap = getattr(args, "anchor_deep_gap_pct", None)
    return CompositeStrategyV4(
        scanner=AnchorOvernightScannerV4(
            max_rank=20,
            max_universe_size=2,
            min_body_ret=float(getattr(args, "anchor_min_body", 5.5)),
            top10_min_change=float(getattr(args, "anchor_bo_min_top10", 5.0)),
            top20_min_change=float(getattr(args, "anchor_bo_min_top20", 8.0)),
            max_change_pct=float(getattr(args, "anchor_max_change", 28.0)),
            min_turnover_krw=50_000_000_000.0,
            execution_mode=execution_mode,
            leader_only=bool(getattr(args, "anchor_leader_only", False)),
            skip_bull_leader=bool(getattr(args, "anchor_skip_bull_leader", False)),
            regime_caps=bool(getattr(args, "anchor_regime_caps", True)),
        ),
        entry=AnchorCloseEntryV4(collar_cap_pct=0.010, fixed_notional_krw=5_000_000.0),
        exit_policy=AnchorOvernightExitV4(
            hold_minutes=max(0, int(hold_minutes)) if hold_minutes is not None else 0,
            execution_mode=execution_mode,
            deep_gap_exit_pct=float(deep_gap) if deep_gap is not None else None,
        ),
        total_capital=float(getattr(args, "capital", 10_000_000.0)),
        max_daily_positions=base_slots,
        base_slots=base_slots,
        dynamic_slots=False,
        execution_mode=execution_mode,
        name="Composite_anchor_overnight_v4",
        strategy_id="anchor_overnight",
        allow_overnight=True,
        enable_premarket=False,
        market_rules=KrxEquityMarketRules(),
    )


def build_v4_strategies(
    args: argparse.Namespace, execution_mode: ExecutionMode = "pessimistic"
) -> list[CompositeStrategyV4]:
    """Assemble the strategies in the selected profile."""
    resolve_strategy_name(args)
    return [build_anchor_overnight_strategy(args, execution_mode)]


def build_v4_strategy(
    args: argparse.Namespace, execution_mode: ExecutionMode
) -> CompositeStrategyV4:
    """Assembles primary `CompositeStrategyV4` from CLI arguments and ambiguity mode."""
    return build_v4_strategies(args, execution_mode)[0]
