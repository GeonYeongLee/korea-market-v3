"""
Anchor Overnight Scanner (alpha1 body55 Top-2) for Korea Market v4.
Pure synchronous, zero I/O, zero 15:30 lookahead: selects at most two candidates
from data at or before 15:19.
"""

from __future__ import annotations

from datetime import date, time

from v4.interfaces import IScannerComponent
from v4.models import (
    ConditionCandidate,
    ExecutionMode,
    IntradaySnapshot,
    MinuteBar,
    ScreenerCandidate,
    SymbolFeatures,
)


def _clip(val: float, lo: float, hi: float) -> float:
    return lo if val < lo else (hi if val > hi else val)


def compute_score_alpha1(
    to_rank: int, upper_shadow: float, ratio_60d: float, body_ret: float
) -> float:
    """Champion 4-factor closing-auction breakout score."""
    s_rank = (20.0 - _clip(float(to_rank), 1.0, 20.0)) / 19.0
    s_shadow = (0.10 - _clip(float(upper_shadow), 0.0, 0.10)) / 0.10
    s_60d = (_clip(float(ratio_60d), 0.95, 1.10) - 0.95) / 0.15
    s_body = (_clip(float(body_ret), 5.0, 15.0) - 5.0) / 10.0
    return (s_rank * 0.25) + (s_shadow * 0.35) + (s_60d * 0.20) + (s_body * 0.20)


class AnchorOvernightScannerV4(IScannerComponent):
    """Unconditional alpha1 Top-2 scanner over the regular-session turnover pool."""

    name: str = "anchor_overnight_scanner"

    def __init__(
        self,
        start_time: time = time(15, 20),
        end_time: time = time(15, 29),
        max_rank: int = 20,
        max_universe_size: int = 2,
        min_body_ret: float = 5.5,
        min_turnover_krw: float = 50_000_000_000.0,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.base_start_time, self.base_end_time = start_time, end_time
        self.start_time, self.end_time = start_time, end_time
        self.max_rank, self.max_universe_size = int(max_rank), int(max_universe_size)
        self.min_body_ret = float(min_body_ret)
        self.min_turnover_krw = float(min_turnover_krw)
        self.execution_mode: ExecutionMode = execution_mode

        self._prev_closes: dict[str, float] = {}
        self._features: dict[str, SymbolFeatures] = {}
        self._day_opens: dict[str, float] = {}
        self._selected_map: dict[str, ScreenerCandidate] = {}
        self._auction_disabled_today: bool = False

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        if execution_mode is not None:
            self.execution_mode = execution_mode
        self._prev_closes = dict(prev_closes) if prev_closes else {}
        self._features = dict(features) if features else {}
        self._day_opens.clear()
        self._selected_map.clear()
        self._auction_disabled_today = market_close_time < time(15, 20)
        if self._auction_disabled_today:
            self.start_time = self.end_time = time(23, 59)
        else:
            self.start_time = self.base_start_time
            self.end_time = min(self.base_end_time, market_close_time)

    def select_from_screener(self, candidates: list[ScreenerCandidate]) -> list[ScreenerCandidate]:
        """Unconditionally selects alpha1 Top-2 from the body55 regular-session pool."""
        if self._auction_disabled_today or self.max_universe_size <= 0:
            return []
        pool = [
            c
            for c in candidates
            if 0 < c.turnover_rank <= self.max_rank
            and c.turnover >= self.min_turnover_krw
            and c.day_open > 0.0
            and c.current_price > 0.0
            and c.prev_close > 0.0
            and c.body_ret >= self.min_body_ret
        ]
        for c in pool:
            c.tier = 1
            c.score = compute_score_alpha1(c.turnover_rank, c.upper_shadow, c.ratio_60d, c.body_ret)
        pool.sort(key=lambda c: (-c.score, -c.turnover, c.symbol))
        selected = pool[: self.max_universe_size]
        self._selected_map = {c.symbol: c for c in selected}
        for c in selected:
            if c.day_open > 0.0:
                self._day_opens[c.symbol] = c.day_open
        return selected

    def get_selected(self, symbol: str) -> ScreenerCandidate | None:
        return self._selected_map.get(symbol)

    def get_day_open(self, symbol: str) -> float | None:
        return self._day_opens.get(symbol)

    def get_prev_close(self, symbol: str) -> float | None:
        return self._prev_closes.get(symbol)

    def register_day_open(
        self, symbol: str, day_open: float, krx_day_low: float = 0.0, prev_close: float = 0.0
    ) -> None:
        if day_open > 0.0 and symbol not in self._day_opens:
            self._day_opens[symbol] = day_open
        if prev_close > 0.0 and symbol not in self._prev_closes:
            self._prev_closes[symbol] = prev_close

    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        if (
            not self._auction_disabled_today
            and self.start_time <= bar.time <= self.end_time
            and bar.symbol in self._selected_map
        ):
            return [bar.symbol]
        return None

    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        return cand.symbol in self._selected_map
