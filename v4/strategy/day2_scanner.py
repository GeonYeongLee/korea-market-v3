"""
Day-2 Post-Limit-Up Opening Gap-Down Mean-Reversion Scanner (v4 Lego Block).
Strictly causal, pure sync, Zero-I/O DIP compliant (<= 300 lines).
"""

from __future__ import annotations

from datetime import date, time
from statistics import median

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


class Day2GapDownScannerV4(IScannerComponent):
    """
    Selects Day-1 KRX surge stocks (`+25.0% ~ +30.8%`, `>= 50B KRW`) that gap down
    at the Day-2 open (`<= -1.0%`) when the morning top-20 turnover median is non-negative.
    """

    name: str = "day2_gapdown_scanner"
    uses_screener: bool = True

    def __init__(
        self,
        entry_time: time = time(9, 15),
        min_prev_day_change: float = 25.0,
        max_prev_day_change: float = 30.8,
        min_prev_day_turnover: float = 50_000_000_000.0,
        max_opening_gap_pct: float = -1.0,
        min_mkt_med: float = 0.0,
        min_price: float = 2_000.0,
        max_universe_size: int = 2,
        market_top_n: int = 20,
        skip_late_open: bool = True,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.entry_time = entry_time
        self.start_time = entry_time
        self.end_time = entry_time
        self.min_prev_day_change = float(min_prev_day_change)
        self.max_prev_day_change = float(max_prev_day_change)
        self.min_prev_day_turnover = float(min_prev_day_turnover)
        self.max_opening_gap_pct = float(max_opening_gap_pct)
        self.min_mkt_med = float(min_mkt_med)
        self.min_price = float(min_price)
        self.max_universe_size = max(1, int(max_universe_size))
        self.market_top_n = max(5, int(market_top_n))
        self.skip_late_open = bool(skip_late_open)
        self.execution_mode: ExecutionMode = execution_mode

        self._disabled_today: bool = False
        self._watchlist: dict[str, tuple[float, float]] = {}

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        _ = (current_date, prev_closes, market_close_time)
        if execution_mode is not None:
            self.execution_mode = execution_mode
        self._watchlist.clear()
        self._disabled_today = bool(self.skip_late_open and market_open_time > time(9, 0))
        if self._disabled_today or not features:
            return
        for sym, feat in features.items():
            p_chg = float(feat.prev_day_change_pct)
            p_to = float(feat.prev_day_turnover)
            if (
                self.min_prev_day_change <= p_chg <= self.max_prev_day_change
                and p_to >= self.min_prev_day_turnover
            ):
                self._watchlist[sym] = (p_chg, p_to)

    def requested_extra_symbols(self) -> set[str]:
        """Returns Day-1 surge watchlist symbols so the screener always quotes them."""
        if self._disabled_today:
            return set()
        return set(self._watchlist)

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

    def _compute_mkt_med(self, candidates: list[ScreenerCandidate]) -> float | None:
        ranked = [c for c in candidates if c.turnover_rank > 0 and c.prev_close > 0.0]
        ranked.sort(key=lambda c: (c.turnover_rank, c.symbol))
        top = ranked[: self.market_top_n]
        chgs = [c.change_pct for c in top if c.day_open > 0.0 and c.current_price > 0.0]
        if len(chgs) < 5:
            return None
        return float(median(chgs))

    def select_from_screener(
        self, candidates: list[ScreenerCandidate]
    ) -> list[ScreenerCandidate]:
        """Permutation-invariant deterministic selection using strictly causal data < entry_time."""
        if self._disabled_today or not candidates:
            return []
        mkt_med = self._compute_mkt_med(candidates)
        if mkt_med is None or mkt_med < self.min_mkt_med:
            return []

        eligible: list[tuple[float, float, float, ScreenerCandidate]] = []
        for cand in candidates:
            if cand.day_open <= 0.0 or cand.prev_close <= 0.0 or cand.current_price < self.min_price:
                continue
            if cand.current_price >= krx_upper_limit_price(cand.prev_close):
                continue
            opening_gap = (cand.day_open / cand.prev_close - 1.0) * 100.0
            if opening_gap > self.max_opening_gap_pct:
                continue

            p_chg = cand.metadata.get("prev_day_change_pct")
            p_to = cand.metadata.get("prev_day_turnover")
            if p_chg is None or p_to is None or float(p_to) <= 0.0:
                wl = self._watchlist.get(cand.symbol)
                if wl is None:
                    continue
                p_chg, p_to = wl
            p_chg_f, p_to_f = float(p_chg), float(p_to)
            if not (
                self.min_prev_day_change <= p_chg_f <= self.max_prev_day_change
                and p_to_f >= self.min_prev_day_turnover
            ):
                continue

            cand.metadata["prev_day_change_pct"] = p_chg_f
            cand.metadata["prev_day_turnover"] = p_to_f
            cand.metadata["opening_gap"] = opening_gap
            cand.metadata["mkt_med"] = mkt_med
            eligible.append((p_to_f, p_chg_f, opening_gap, cand))

        eligible.sort(key=lambda item: (-item[0], item[3].symbol))
        return [item[3] for item in eligible[: self.max_universe_size]]
