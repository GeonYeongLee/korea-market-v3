"""
Unified Strategy Factory for Korea Market v4.
Builds `anchor_overnight`, `day2_gapdown`, and `combined` composite profiles.
"""

from __future__ import annotations

import argparse
from datetime import time

from v4.market_rules import KrxEquityMarketRules
from v4.models import ExecutionMode
from v4.strategy.anchor_entry import AnchorCloseEntryV4
from v4.strategy.anchor_exit import AnchorOvernightExitV4
from v4.strategy.anchor_scanner import AnchorOvernightScannerV4
from v4.strategy.composite import CompositeStrategyV4
from v4.strategy.day2_entry import Day2GapDownEntryV4
from v4.strategy.day2_exit import Day2GapDownExitV4
from v4.strategy.day2_scanner import Day2GapDownScannerV4
from v4.strategy.krx_open_panic_entry import KrxOpenPanicEntryV4
from v4.strategy.krx_open_panic_scanner import KrxOpenPanicScannerV4
from v4.strategy.nxt_pm_panic_entry import NxtPmPanicEntryV4
from v4.strategy.nxt_pm_panic_exit import NxtPmPanicExitV4
from v4.strategy.nxt_pm_panic_scanner import NxtPmPanicScannerV4
from v4.strategy.open_panic_entry import OpenPanicEntryV4
from v4.strategy.open_panic_exit import OpenPanicExitV4
from v4.strategy.open_panic_scanner import OpenPanicScannerV4

STRATEGY_PROFILES = (
    "anchor_overnight",
    "day2_gapdown",
    "open_panic_mr",
    "krx_open_panic_mr",
    "nxt_pm_panic_mr",
    "combined",
    "intraday_combined",
    "all",
)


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


def build_day2_gapdown_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
) -> CompositeStrategyV4:
    slots = max(1, int(getattr(args, "day2_slots", 2) or 2))
    sl_pct = float(getattr(args, "day2_sl_pct", 0.06))
    tp_pct = float(getattr(args, "day2_tp_pct", 0.10))
    hold_minutes = max(1, int(getattr(args, "day2_hold_minutes", 120)))
    min_mkt_med = float(getattr(args, "day2_min_mkt_med", 0.0))
    return CompositeStrategyV4(
        scanner=Day2GapDownScannerV4(
            entry_time=time(9, 15),
            min_prev_day_change=25.0,
            max_prev_day_change=30.8,
            min_prev_day_turnover=50_000_000_000.0,
            max_opening_gap_pct=-1.0,
            min_mkt_med=min_mkt_med,
            min_price=2_000.0,
            max_universe_size=slots,
            market_top_n=20,
            skip_late_open=True,
            execution_mode=execution_mode,
        ),
        entry=Day2GapDownEntryV4(entry_time=time(9, 15), collar_cap_pct=0.015),
        exit_policy=Day2GapDownExitV4(
            sl_pct=sl_pct,
            tp_pct=tp_pct,
            hold_minutes=hold_minutes,
            hard_timeout=time(15, 15),
            execution_mode=execution_mode,
        ),
        total_capital=float(getattr(args, "capital", 10_000_000.0)),
        max_daily_positions=slots,
        base_slots=slots,
        dynamic_slots=False,
        execution_mode=execution_mode,
        name="Composite_day2_gapdown_v4",
        strategy_id="day2_gapdown",
        allow_overnight=False,
        enable_premarket=False,
        market_rules=KrxEquityMarketRules(),
    )


def build_anchor_overnight_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
) -> CompositeStrategyV4:
    base_slots = int(getattr(args, "anchor_slots", 2) or 2)
    hold_minutes = getattr(args, "anchor_hold_minutes", None)
    deep_gap = getattr(args, "anchor_deep_gap_pct", None)
    use_pm_exit = bool(getattr(args, "anchor_premarket_exit", True))
    pm_collar = float(getattr(args, "anchor_pm_collar", 0.002))
    return CompositeStrategyV4(
        scanner=AnchorOvernightScannerV4(
            max_rank=20,
            max_universe_size=base_slots,
            min_body_ret=float(getattr(args, "anchor_min_body", 5.5)),
            top10_min_change=float(getattr(args, "anchor_bo_min_top10", 8.0)),
            top20_min_change=float(getattr(args, "anchor_bo_min_top20", 10.0)),
            max_change_pct=float(getattr(args, "anchor_max_change", 22.0)),
            min_turnover_krw=50_000_000_000.0,
            execution_mode=execution_mode,
            leader_only=bool(getattr(args, "anchor_leader_only", False)),
            skip_bull_leader=bool(getattr(args, "anchor_skip_bull_leader", False)),
            regime_caps=bool(getattr(args, "anchor_regime_caps", False)),
            allow_bleed_bo=bool(getattr(args, "anchor_bleed_bo", False)),
            allow_mild_leader=bool(getattr(args, "anchor_mild_leader", False)),
        ),
        entry=AnchorCloseEntryV4(collar_cap_pct=0.010, fixed_notional_krw=5_000_000.0),
        exit_policy=AnchorOvernightExitV4(
            hold_minutes=max(0, int(hold_minutes)) if hold_minutes is not None else 0,
            execution_mode=execution_mode,
            deep_gap_exit_pct=float(deep_gap) if deep_gap is not None else None,
            premarket_exit_time=time(8, 30) if use_pm_exit else None,
            premarket_profit_only=True,
            premarket_collar_pct=pm_collar,
        ),
        total_capital=float(getattr(args, "capital", 10_000_000.0)),
        max_daily_positions=base_slots,
        base_slots=base_slots,
        dynamic_slots=False,
        execution_mode=execution_mode,
        name="Composite_anchor_overnight_v4",
        strategy_id="anchor_overnight",
        allow_overnight=True,
        enable_premarket=use_pm_exit,
        market_rules=KrxEquityMarketRules(),
    )


def build_open_panic_mr_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
) -> CompositeStrategyV4:
    slots = max(1, int(getattr(args, "open_slots", 2) or 2))
    max_p4d = float(getattr(args, "open_p4d_max", -12.0))
    max_gap = float(getattr(args, "open_gap_max", -6.0))
    min_adto20 = float(getattr(args, "open_min_adto20", 5_000_000_000.0))
    hold_minutes = max(1, int(getattr(args, "open_hold_minutes", 10)))
    sl_pct = max(0.0, float(getattr(args, "open_sl_pct", 0.0)))
    tp_pct = max(0.0, float(getattr(args, "open_tp_pct", 0.0)))
    return CompositeStrategyV4(
        scanner=OpenPanicScannerV4(
            scan_time=time(8, 59),
            max_prev_4d_ret=max_p4d,
            min_prior_adto20=min_adto20,
            max_opening_gap_pct=max_gap,
            min_price=2_000.0,
            max_universe_size=slots,
            skip_late_open=True,
            execution_mode=execution_mode,
        ),
        entry=OpenPanicEntryV4(scan_time=time(8, 59), collar_cap_pct=0.015),
        exit_policy=OpenPanicExitV4(
            hold_minutes=hold_minutes,
            hard_timeout=time(9, 14),
            sl_pct=sl_pct,
            tp_pct=tp_pct,
            execution_mode=execution_mode,
        ),
        total_capital=float(getattr(args, "capital", 10_000_000.0)),
        max_daily_positions=slots,
        base_slots=slots,
        dynamic_slots=False,
        execution_mode=execution_mode,
        name="Composite_open_panic_mr_v4",
        strategy_id="open_panic_mr",
        allow_overnight=False,
        enable_premarket=False,
        market_rules=KrxEquityMarketRules(),
    )


def build_krx_open_panic_mr_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
) -> CompositeStrategyV4:
    slots = max(1, int(getattr(args, "krx_open_slots", 2) or 2))
    max_gap = float(getattr(args, "krx_open_gap_max", -4.0))
    max_r5 = float(getattr(args, "krx_open_r5_max", -6.0))
    max_rank = max(1, int(getattr(args, "krx_open_max_rank", 100) or 100))
    hold_minutes = max(1, int(getattr(args, "krx_open_hold_minutes", 8) or 8))
    bull_only = bool(getattr(args, "krx_open_bull_only", True))
    return CompositeStrategyV4(
        scanner=KrxOpenPanicScannerV4(
            scan_time=time(9, 2),
            max_opening_gap_pct=max_gap,
            max_prev_5d_ret=max_r5,
            max_turnover_rank=max_rank,
            min_price=2_000.0,
            max_universe_size=slots,
            bull_only=bull_only,
            skip_late_open=True,
            execution_mode=execution_mode,
        ),
        entry=KrxOpenPanicEntryV4(entry_time=time(9, 2), collar_cap_pct=0.015),
        exit_policy=OpenPanicExitV4(
            hold_minutes=hold_minutes,
            hard_timeout=time(9, 14),
            sl_pct=0.0,
            tp_pct=0.0,
            execution_mode=execution_mode,
        ),
        total_capital=float(getattr(args, "capital", 10_000_000.0)),
        max_daily_positions=slots,
        base_slots=slots,
        dynamic_slots=False,
        execution_mode=execution_mode,
        name="Composite_krx_open_panic_mr_v4",
        strategy_id="krx_open_panic_mr",
        allow_overnight=False,
        enable_premarket=False,
        market_rules=KrxEquityMarketRules(),
    )


def build_nxt_pm_panic_mr_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
) -> CompositeStrategyV4:
    slots = max(1, int(getattr(args, "nxt_pm_slots", 2) or 2))
    max_gap = float(getattr(args, "nxt_pm_gap_max", -6.0))
    min_to = float(getattr(args, "nxt_pm_min_turnover", 200_000_000.0))
    hold_minutes = max(1, int(getattr(args, "nxt_pm_hold_minutes", 28) or 28))
    buy_collar = max(0.0, float(getattr(args, "nxt_pm_buy_collar", 0.002)))
    sell_collar = max(0.0, float(getattr(args, "nxt_pm_sell_collar", 0.002)))
    return CompositeStrategyV4(
        scanner=NxtPmPanicScannerV4(
            scan_time=time(8, 2),
            max_pm_gap_pct=max_gap,
            min_pm_turnover=min_to,
            min_price=2_000.0,
            max_universe_size=slots,
            skip_late_open=True,
            execution_mode=execution_mode,
        ),
        entry=NxtPmPanicEntryV4(entry_time=time(8, 2), buy_collar_pct=buy_collar),
        exit_policy=NxtPmPanicExitV4(
            hold_minutes=hold_minutes,
            pm_cutoff=time(8, 49),
            hard_timeout=time(8, 55),
            sell_collar_pct=sell_collar,
            execution_mode=execution_mode,
        ),
        total_capital=float(getattr(args, "capital", 10_000_000.0)),
        max_daily_positions=slots,
        base_slots=slots,
        dynamic_slots=False,
        execution_mode=execution_mode,
        name="Composite_nxt_pm_panic_mr_v4",
        strategy_id="nxt_pm_panic_mr",
        allow_overnight=False,
        enable_premarket=True,
        market_rules=KrxEquityMarketRules(),
    )


def build_v4_strategies(
    args: argparse.Namespace, execution_mode: ExecutionMode = "pessimistic"
) -> list[CompositeStrategyV4]:
    """Assemble the strategies in the selected profile."""
    profile = resolve_strategy_name(args)
    if profile == "day2_gapdown":
        return [build_day2_gapdown_strategy(args, execution_mode)]
    if profile == "open_panic_mr":
        return [build_open_panic_mr_strategy(args, execution_mode)]
    if profile == "krx_open_panic_mr":
        return [build_krx_open_panic_mr_strategy(args, execution_mode)]
    if profile == "nxt_pm_panic_mr":
        return [build_nxt_pm_panic_mr_strategy(args, execution_mode)]
    if profile == "intraday_combined":
        return [
            build_open_panic_mr_strategy(args, execution_mode),
            build_day2_gapdown_strategy(args, execution_mode),
        ]
    if profile == "all":
        return [
            build_anchor_overnight_strategy(args, execution_mode),
            build_nxt_pm_panic_mr_strategy(args, execution_mode),
            build_open_panic_mr_strategy(args, execution_mode),
            build_krx_open_panic_mr_strategy(args, execution_mode),
            build_day2_gapdown_strategy(args, execution_mode),
        ]
    if profile == "combined":
        return [
            build_anchor_overnight_strategy(args, execution_mode),
            build_day2_gapdown_strategy(args, execution_mode),
        ]
    return [build_anchor_overnight_strategy(args, execution_mode)]


def build_v4_strategy(
    args: argparse.Namespace, execution_mode: ExecutionMode
) -> CompositeStrategyV4:
    """Assembles primary `CompositeStrategyV4` from CLI arguments and ambiguity mode."""
    return build_v4_strategies(args, execution_mode)[0]
