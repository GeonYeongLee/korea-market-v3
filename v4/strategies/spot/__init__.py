"""Auto-discovered Spot Strategy Package & Combined Profile Registration."""
from __future__ import annotations

from datetime import time
from typing import Any, Tuple

from v4.core.models import ExecutionMode
from v4.core.ports import SpotStrategyBlueprint
from v4.core.registry import StrategyRegistry
from v4.strategies.spot.kr_all_weather import build_kr_all_weather_blueprint
from v4.strategies.spot.kr_anchor_overnight import build_kr_anchor_overnight_blueprint


def build_combined_spot_blueprints(
    *,
    execution_mode: ExecutionMode = "pessimistic",
    capital: float = 10_000_000.0,
    slots: int | None = None,
    dynamic: bool = True,
    strict_v3_parity: bool = False,
    min_gap: float | None = None,
    max_gap: float | None = None,
    max_mae: float | None = None,
    **kwargs: Any,
) -> tuple[SpotStrategyBlueprint, SpotStrategyBlueprint]:
    return (
        build_kr_all_weather_blueprint(
            execution_mode=execution_mode,
            capital=capital,
            slots=slots,
            dynamic=dynamic,
            strict_v3_parity=strict_v3_parity,
            min_gap=min_gap,
            max_gap=max_gap,
            max_mae=max_mae,
            hard_timeout_override=time(15, 15),
        ),
        build_kr_anchor_overnight_blueprint(
            execution_mode=execution_mode,
            capital=capital,
            slots=slots,
        ),
    )


StrategyRegistry.register("combined", build_combined_spot_blueprints)

__all__ = [
    "build_combined_spot_blueprints",
    "build_kr_all_weather_blueprint",
    "build_kr_anchor_overnight_blueprint",
]
