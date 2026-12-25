"""
NXT Premarket Open-Panic Mean-Reversion Scanner (`FAM_A`, v4 Lego Block).
Selects NXT-eligible stocks at `08:02` with `pm_open >= 2,000 KRW`,
`-35% < pm_gap <= -5%`, and `08:00~08:01` cumulative turnover >= 200M KRW.
Pure sync, Zero-I/O DIP compliant (<= 300 lines).
"""

from __future__ import annotations

from datetime import date, time

from core.krx_ticks import krx_upper_limit_price
from v4.interfaces import IScannerComponent
from v4.models import (
    ConditionCandidate,
    ExecutionMode,
    IntradaySnapshot,
    MinuteBar,
    ScreenerCandidate,
    SymbolFeatures,
)


class NxtPmPanicScannerV4(IScannerComponent):
    """Causal `08:02` NXT premarket panic scanner for `nxt_pm_panic_mr`."""

    name: str = "nxt_pm_panic_scanner"
    uses_screener: bool = True

    def __init__(
        self,
        scan_time: time = time(8, 2),
        max_pm_gap_pct: float = -6.0,
        min_pm_gap_pct: float = -35.0,
        min_pm_turnover: float = 200_000_000.0,
        min_price: float = 2_000.0,
        max_universe_size: int = 2,
        screener_max_candidates: int = 120,
        skip_late_open: bool = True,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.scan_time = scan_time
        self.start_time = scan_time
        self.end_time = scan_time
        self.max_pm_gap_pct = float(max_pm_gap_pct)
        self.min_pm_gap_pct = float(min_pm_gap_pct)
        self.min_pm_turnover = float(min_pm_turnover)
        self.min_price = float(min_price)
        self.max_universe_size = max(1, int(max_universe_size))
        self.screener_max_candidates = max(1, int(screener_max_candidates))
        self.skip_late_open = bool(skip_late_open)
        self.execution_mode: ExecutionMode = execution_mode
        self._disabled_today: bool = False

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        _ = (current_date, prev_closes, features, market_close_time)
        if execution_mode is not None:
            self.execution_mode = execution_mode
        self._disabled_today = bool(self.skip_late_open and market_open_time > time(9, 0))

    def requested_extra_symbols(self) -> set[str]:
        return set()

    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        _ = (current_date, bar)
        return None

    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        _ = (cand, snapshot, recent_bars)
        return False

    def select_from_screener(
        self, candidates: list[ScreenerCandidate]
    ) -> list[ScreenerCandidate]:
        """Permutation-invariant deterministic ranking (deepest premarket gap first)."""
        if self._disabled_today or not candidates:
            return []

        eligible: list[tuple[float, str, ScreenerCandidate]] = []
        for cand in candidates:
            if cand.is_nxt_eligible is False:
                continue
            if cand.day_open < self.min_price or cand.prev_close <= 0.0 or cand.current_price <= 0.0:
                continue
            if cand.current_price >= krx_upper_limit_price(cand.prev_close):
                continue
            pm_to = float(cand.metadata.get("pm_turnover", cand.turnover) or 0.0)
            if pm_to < self.min_pm_turnover:
                continue
            pm_gap = (cand.day_open / cand.prev_close - 1.0) * 100.0
            if pm_gap <= self.min_pm_gap_pct or pm_gap > self.max_pm_gap_pct:
                continue
            cand.metadata["pm_gap"] = pm_gap
            cand.metadata["pm_turnover"] = pm_to
            eligible.append((pm_gap, cand.symbol, cand))

        eligible.sort(key=lambda item: (item[0], item[1]))
        return [item[2] for item in eligible[: self.max_universe_size]]
