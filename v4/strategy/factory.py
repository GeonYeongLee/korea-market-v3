"""
Unified Strategy Factory for Korea Market v4.
Builds single- or multi-strategy profiles (`all_weather`, `anchor_overnight`, `combined`).
"""

from __future__ import annotations

import argparse
from datetime import time
from typing import Any

from v4.market_rules import KrxEquityMarketRules
from v4.models import ExecutionMode
from v4.strategy.anchor_entry import AnchorCloseEntryV4
from v4.strategy.anchor_exit import AnchorOvernightExitV4
from v4.strategy.anchor_scanner import AnchorOvernightScannerV4
from v4.strategy.composite import CompositeStrategyV4
from v4.strategy.entry import AllWeatherEntryV4
from v4.strategy.exit import AllWeatherExitV4
from v4.strategy.scanner import AllWeatherScannerV4
from v4.strategy.vcp_entry import VcpIntradayEntryV4
from v4.strategy.vcp_exit import VcpIntradayExitV4
from v4.strategy.vcp_scanner import VcpIntradayScannerV4


def resolve_strategy_name(args: argparse.Namespace) -> str:
    explicit = getattr(args, "strategy", None)
    if explicit:
        return str(explicit)
    s, e, x = (
        getattr(args, "scanner", "all_weather"),
        getattr(args, "entry", "all_weather"),
        getattr(args, "exit", "all_weather"),
    )
    if (s, e, x) == ("all_weather", "all_weather", "all_weather"):
        return "all_weather"
    if (s, e, x) == ("anchor_overnight", "anchor_overnight", "anchor_overnight"):
        return "anchor_overnight"
    raise ValueError(
        f"Unsupported strategy components: ({s!r}, {e!r}, {x!r}). Use --strategy {{all_weather,anchor_overnight,combined}}."
    )


def build_all_weather_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode = "pessimistic",
    *,
    hard_timeout_override: time | None = None,
) -> CompositeStrategyV4:
    strict_parity = bool(getattr(args, "strict_v3_parity", False))
    dynamic = bool(getattr(args, "dynamic", True))
    slots = getattr(args, "slots", None)
    base_slots = int(slots) if slots is not None else 2

    raw_min_gap, raw_max_gap, raw_max_mae = (
        getattr(args, "min_gap", None),
        getattr(args, "max_gap", None),
        getattr(args, "max_mae", None),
    )
    scanner = AllWeatherScannerV4(
        min_gap_pct=0.000 if raw_min_gap is None else float(raw_min_gap),
        max_gap_pct=0.060 if raw_max_gap is None else float(raw_max_gap),
        max_mae_pct=-0.012 if raw_max_mae is None else float(raw_max_mae),
        use_dynamic_turnover=dynamic,
        # Built-in ADTO cap (50B, scanner default): the >=50B bucket was the
        # weakest in every period (win 42-48% vs 53-58% below); excluding it
        # and letting freed slots flow to smaller names gained +0.15M..+3.94M
        # per period in the 876-trade sweep. No factory flag.
        shift_to_market_open=not strict_parity,
        execution_mode=execution_mode,
        optimistic_prior_mae=not strict_parity,
    )
    entry = AllWeatherEntryV4(use_dynamic_breakout=dynamic, shift_to_market_open=not strict_parity)
    exit_kwargs: dict[str, Any] = {
        "execution_mode": execution_mode,
        "use_dynamic_targets": dynamic,
        # Default OFF (2026 ablation): a completed Bar 0 candle's intra-bar low
        # is unknowable in live tick time, so the bar-level GRACE stop-out is a
        # structural over-pessimism with no live counterpart. Only v3-parity
        # runs (which mirror the retired v3 bar engine) re-enable it.
        # The live tick path (`tick is not None` in evaluate_exit) is unaffected.
        # Failed-Bar0 shape cut is built into AllWeatherExitV4 (no flag).
        "enable_bar0_bar_sl": strict_parity,
    }
    if hard_timeout_override is not None:
        exit_kwargs["hard_timeout"] = hard_timeout_override

    return CompositeStrategyV4(
        scanner=scanner,
        entry=entry,
        exit_policy=AllWeatherExitV4(**exit_kwargs),
        total_capital=float(getattr(args, "capital", 10_000_000.0)),
        max_daily_positions=base_slots,
        base_slots=base_slots,
        dynamic_slots=(slots is None),
        # Built-in slot reuse: slots count concurrent holdings, not cumulative
        # trades; a freed slot refills until the daily cap (4 trades).
        # Sweep (876 trades): +0.27M..+3.16M per period vs cumulative slots.
        max_trades_per_day=4,
        execution_mode=execution_mode,
        name="Composite_all_weather_v4",
        strategy_id="all_weather",
        allow_overnight=False,
        enable_premarket=False,
        market_rules=KrxEquityMarketRules(),
    )


def _resolve_anchor_hold_minutes(args: argparse.Namespace, profile: str) -> int:
    """Anchor gap<0 hold minutes: explicit CLI value wins, else unified 0 (08:55 KRX open auction).

    2-year causal A/B (541 trades) confirmed hold=0 (KRX open auction exit) dominates
    hold=30 on PnL (+17.71M vs +15.92M / +9.71M), PF (1.82 vs 1.57), and MDD (9.36% vs 17.39%).
    """
    _ = profile
    explicit = getattr(args, "anchor_hold_minutes", None)
    if explicit is not None:
        return max(0, int(explicit))
    return 0


def _resolve_anchor_deep_gap_pct(args: argparse.Namespace, profile: str) -> float | None:
    """Deep-gap immediate-exit threshold (%): explicit CLI wins, else unified None.

    Unified with hold=0 default (all overnight positions exit cleanly at the KRX
    opening call auction without intraday gap discrimination).
    """
    _ = profile
    explicit = getattr(args, "anchor_deep_gap_pct", None)
    if explicit is not None:
        return float(explicit)
    return None


def build_anchor_overnight_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode,
    *,
    profile: str,
) -> CompositeStrategyV4:
    # Anchor: regime-adaptive selection (46ffa0b scanner) at a fixed
    # 5,000,000 KRW per symbol; the CLI --slots value is ignored for this profile.
    base_slots = 2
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
            regime_caps=bool(getattr(args, "anchor_regime_caps", True)),
        ),
        entry=AnchorCloseEntryV4(collar_cap_pct=0.010, fixed_notional_krw=5_000_000.0),
        exit_policy=AnchorOvernightExitV4(
            hold_minutes=_resolve_anchor_hold_minutes(args, profile),
            execution_mode=execution_mode,
            deep_gap_exit_pct=_resolve_anchor_deep_gap_pct(args, profile),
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


def build_vcp_intraday_strategy(
    args: argparse.Namespace,
    execution_mode: ExecutionMode = "pessimistic",
) -> CompositeStrategyV4:
    """Builds 2-slot VCP Intraday strategy (AM_VCP20 + VCP60_R15) with R7_20 recovery guard."""
    capital = float(getattr(args, "capital", 10_000_000.0))
    scanner = VcpIntradayScannerV4(execution_mode=execution_mode)
    entry = VcpIntradayEntryV4(slot_notional=capital / 2.0, initial_capital=capital)
    scanner.set_slot_check_fn(lambda: entry.blocked_slots)
    exit_policy = VcpIntradayExitV4(execution_mode=execution_mode)
    return CompositeStrategyV4(
        scanner=scanner,
        entry=entry,
        exit_policy=exit_policy,
        total_capital=capital,
        max_daily_positions=2,
        base_slots=2,
        dynamic_slots=False,
        max_trades_per_day=2,
        execution_mode=execution_mode,
        name="Composite_vcp_intraday_v4",
        strategy_id="vcp_intraday",
        allow_overnight=False,
        enable_premarket=False,
        market_rules=KrxEquityMarketRules(),
    )


def build_v4_strategies(
    args: argparse.Namespace, execution_mode: ExecutionMode = "pessimistic"
) -> list[CompositeStrategyV4]:
    """Assembles `CompositeStrategyV4` instances (`all_weather`, `anchor_overnight`, `vcp_intraday`, `combined`, `combined_vcp`)."""
    profile = resolve_strategy_name(args)
    if profile == "all_weather":
        return [build_all_weather_strategy(args, execution_mode)]
    if profile == "anchor_overnight":
        return [build_anchor_overnight_strategy(args, execution_mode, profile=profile)]
    if profile == "vcp_intraday":
        return [build_vcp_intraday_strategy(args, execution_mode)]
    if profile == "combined":
        return [
            build_all_weather_strategy(args, execution_mode, hard_timeout_override=time(15, 15)),
            build_anchor_overnight_strategy(args, execution_mode, profile=profile),
        ]
    if profile == "combined_vcp":
        return [
            build_vcp_intraday_strategy(args, execution_mode),
            build_anchor_overnight_strategy(args, execution_mode, profile=profile),
        ]
    raise ValueError(f"Unknown strategy profile: {profile!r}")


def build_v4_strategy(
    args: argparse.Namespace, execution_mode: ExecutionMode
) -> CompositeStrategyV4:
    """Assembles primary `CompositeStrategyV4` from CLI arguments and ambiguity mode."""
    return build_v4_strategies(args, execution_mode)[0]
