"""Kr All-Weather Spot Strategy Blueprint & Registry Registration."""
from __future__ import annotations

from datetime import time
from typing import Any, Dict, Optional

from v4.core.models import ExecutionMode
from v4.core.ports import DiscoveryMode, SpotStrategyBlueprint
from v4.core.registry import StrategyRegistry
from v4.core.rules import KrxEquityMarketRules
from v4.strategies.spot.kr_all_weather.entry import AllWeatherEntry
from v4.strategies.spot.kr_all_weather.exit import AllWeatherExit
from v4.strategies.spot.kr_all_weather.scanner import AllWeatherScanner


def build_kr_all_weather_blueprint(
    *,
    execution_mode: ExecutionMode = "pessimistic",
    capital: float = 10_000_000.0,
    slots: Optional[int] = None,
    dynamic: bool = True,
    strict_v3_parity: bool = False,
    min_gap: Optional[float] = None,
    max_gap: Optional[float] = None,
    max_mae: Optional[float] = None,
    hard_timeout_override: Optional[time] = None,
    **_: Any,
) -> SpotStrategyBlueprint:
    base_slots = int(slots) if slots is not None else 2
    scanner = AllWeatherScanner(
        min_gap_pct=0.000 if min_gap is None else float(min_gap),
        max_gap_pct=0.060 if max_gap is None else float(max_gap),
        max_mae_pct=-0.012 if max_mae is None else float(max_mae),
        use_dynamic_turnover=dynamic,
        shift_to_market_open=not strict_v3_parity,
        execution_mode=execution_mode,
        optimistic_prior_mae=not strict_v3_parity,
    )
    entry = AllWeatherEntry(use_dynamic_breakout=dynamic, shift_to_market_open=not strict_v3_parity)
    exit_kwargs: Dict[str, Any] = {
        "execution_mode": execution_mode,
        "use_dynamic_targets": dynamic,
        "enable_bar0_bar_sl": not strict_v3_parity,
    }
    if hard_timeout_override is not None:
        exit_kwargs["hard_timeout"] = hard_timeout_override

    return SpotStrategyBlueprint(
        strategy_id="all_weather",
        name="Composite_all_weather_v4",
        discovery_mode=DiscoveryMode.CONDITION_SEARCH,
        scanner=scanner,
        entry=entry,
        exit_policy=AllWeatherExit(**exit_kwargs),
        market_rules=KrxEquityMarketRules(),
        total_capital=float(capital),
        max_daily_positions=base_slots,
        base_slots=base_slots,
        dynamic_slots=(slots is None),
        execution_mode=execution_mode,
        allow_overnight=False,
        enable_premarket=False,
    )


StrategyRegistry.register("kr_all_weather", build_kr_all_weather_blueprint)
StrategyRegistry.register("all_weather", build_kr_all_weather_blueprint)

__all__ = [
    "AllWeatherEntry",
    "AllWeatherExit",
    "AllWeatherScanner",
    "build_kr_all_weather_blueprint",
]
