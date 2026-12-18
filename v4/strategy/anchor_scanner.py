"""
Anchor Overnight Scanner (4-Regime Market-Adaptive Alpha) for Korea Market v4.
Pure synchronous, zero I/O, zero 15:30 lookahead: adapts cross-sectional selection
across BULL / MILD_UP / BLEED / PANIC regimes using strictly <= 15:19 data.
Restored from 46ffa0b (pre-body55 relay) with sizing left to the fixed-notional
entry resolver: regimes change *selection*, never per-name notional.
"""

from __future__ import annotations

import statistics
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta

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


def compute_score_leader(
    to_rank: int, close_loc: float, ratio_60d: float, body_ret: float
) -> float:
    """Top-5 liquid green-leader ranking score."""
    s_rank = (10.0 - _clip(float(to_rank), 1.0, 10.0)) / 9.0
    s_cloc = _clip(float(close_loc), 0.0, 1.0)
    s_60d = (_clip(float(ratio_60d), 0.90, 1.10) - 0.90) / 0.20
    s_body = _clip(float(body_ret), 0.0, 10.0) / 10.0
    return (s_rank * 0.40) + (s_cloc * 0.30) + (s_60d * 0.15) + (s_body * 0.15)


def _close_loc(c: ScreenerCandidate) -> float:
    rng = c.day_high - c.day_low
    return _clip((c.current_price - c.day_low) / rng, 0.0, 1.0) if rng > 0.0 else 0.5


def _open_gap(c: ScreenerCandidate) -> float:
    return ((c.day_open - c.prev_close) / c.prev_close * 100.0) if c.prev_close > 0.0 else 0.0


@dataclass(frozen=True, slots=True)
class _RegimePolicy:
    """Selection-only regime tag + scorer (sizing stays fixed-notional upstream)."""

    name: str
    scorer: Callable[[ScreenerCandidate], float]


# Per-regime notional caps (KRW) for the RT_A sizing variant; None disables
# (flat fixed-notional). Applied via metadata["alloc_frac"] by the composite
# planner with pro-rata scale-down when the day total exceeds capital.
REGIME_NOTIONAL_CAP: dict[str, float] = {
    "BREAKOUT": 7_000_000.0,
    "PANIC": 6_000_000.0,
    "BLEED_BO": 5_000_000.0,
    "BULL_LEADER": 4_000_000.0,
    "MILD_LEADER": 2_500_000.0,
}


class AnchorOvernightScannerV4(IScannerComponent):
    """Cross-sectional 15:20 regime-adaptive closing-auction scanner (zero 15:30 lookahead)."""

    name: str = "anchor_overnight_scanner"

    def __init__(
        self,
        start_time: time = time(15, 20),
        end_time: time = time(15, 29),
        max_rank: int = 20,
        max_universe_size: int = 2,
        min_body_ret: float = 5.5,
        top10_min_change: float = 8.0,
        top10_max_shadow: float = 0.10,
        top20_min_change: float = 10.0,
        top20_max_shadow: float = 0.08,
        max_change_pct: float = 22.0,
        min_turnover_krw: float = 50_000_000_000.0,
        min_ratio_60d: float = 0.98,
        execution_mode: ExecutionMode = "pessimistic",
        *,
        leader_only: bool = False,
        regime_caps: bool = False,
    ) -> None:
        self.base_start_time, self.base_end_time = start_time, end_time
        self.start_time, self.end_time = start_time, end_time
        self.max_rank, self.max_universe_size = int(max_rank), int(max_universe_size)
        self.min_body_ret = float(min_body_ret)
        self.top10_min_change, self.top10_max_shadow = (
            float(top10_min_change),
            float(top10_max_shadow),
        )
        self.top20_min_change, self.top20_max_shadow = (
            float(top20_min_change),
            float(top20_max_shadow),
        )
        self.max_change_pct = float(max_change_pct)
        self.min_turnover_krw, self.min_ratio_60d = float(min_turnover_krw), float(min_ratio_60d)
        self.execution_mode: ExecutionMode = execution_mode
        self.leader_only = bool(leader_only)
        self.regime_caps = bool(regime_caps)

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
        elif market_close_time > time(15, 30):
            ref = datetime.combine(date(2000, 1, 1), market_close_time)
            self.start_time = (ref - timedelta(minutes=10)).time()
            self.end_time = (ref - timedelta(minutes=1)).time()
        else:
            self.start_time = self.base_start_time
            self.end_time = min(self.base_end_time, market_close_time)

    def _qualifies_breakout(self, c: ScreenerCandidate) -> bool:
        if c.body_ret < self.min_body_ret or (
            self.min_ratio_60d > 0.0 and c.ratio_60d < self.min_ratio_60d
        ):
            return False
        min_chg, max_sh = (
            (self.top10_min_change, self.top10_max_shadow)
            if c.turnover_rank <= 10
            else (self.top20_min_change, self.top20_max_shadow)
        )
        return min_chg <= c.change_pct <= self.max_change_pct and c.upper_shadow <= max_sh

    def _qualifies_leader(self, c: ScreenerCandidate) -> bool:
        return (
            c.turnover_rank <= 5
            and 0.0 < c.change_pct <= self.max_change_pct
            and c.body_ret >= 0.5
            and _close_loc(c) >= 0.70
        )

    def _qualifies_panic_rev(self, c: ScreenerCandidate) -> bool:
        return (
            c.turnover_rank <= 15
            and _open_gap(c) <= -0.5
            and c.body_ret >= 1.0
            and _close_loc(c) >= 0.70
            and c.change_pct <= 18.0
        )

    def _rank_and_finalize(
        self,
        buckets: list[tuple[list[ScreenerCandidate], int]],
        policy: _RegimePolicy,
    ) -> list[ScreenerCandidate]:
        selected: list[ScreenerCandidate] = []
        seen: set[str] = set()
        for items, tier in buckets:
            ranked: list[ScreenerCandidate] = []
            for c in items:
                if c.symbol in seen:
                    continue
                c.tier, c.score = tier, policy.scorer(c)
                ranked.append(c)
            ranked.sort(key=lambda c: (-c.score, -c.turnover, c.symbol))
            for c in ranked:
                if len(selected) >= self.max_universe_size:
                    break
                seen.add(c.symbol)
                selected.append(c)
        for c in selected:
            c.metadata["regime"] = policy.name
            if self.regime_caps:
                cap = REGIME_NOTIONAL_CAP.get(policy.name)
                if cap is not None and cap > 0.0:
                    c.metadata["alloc_frac"] = cap / 10_000_000.0
        return selected

    def select_from_screener(self, candidates: list[ScreenerCandidate]) -> list[ScreenerCandidate]:
        """Adapts selection across BULL / MILD_UP / BLEED / PANIC regimes (<=15:19)."""
        if self._auction_disabled_today or self.max_universe_size <= 0:
            return []
        top_chg = [c.change_pct for c in candidates if 0 < c.turnover_rank <= self.max_rank]
        mkt_med = statistics.median(top_chg) if len(top_chg) >= 5 else 0.0
        pool = [
            c
            for c in candidates
            if 0 < c.turnover_rank <= self.max_rank
            and c.turnover >= self.min_turnover_krw
            and c.day_open > 0.0
            and c.current_price > 0.0
            and c.prev_close > 0.0
        ]

        def bo_fn(c: ScreenerCandidate) -> float:
            return compute_score_alpha1(c.turnover_rank, c.upper_shadow, c.ratio_60d, c.body_ret)

        def ldr_fn(c: ScreenerCandidate) -> float:
            return compute_score_leader(c.turnover_rank, _close_loc(c), c.ratio_60d, c.body_ret)

        selected: list[ScreenerCandidate]
        if mkt_med <= -1.5:
            rev = [c for c in pool if self._qualifies_panic_rev(c)]
            selected = self._rank_and_finalize(
                [(rev, 2)], _RegimePolicy("PANIC", lambda c: c.turnover)
            )
        else:
            bo = [] if self.leader_only else [c for c in pool if self._qualifies_breakout(c)]
            if bo:
                selected = self._rank_and_finalize(
                    [(bo, 1)],
                    _RegimePolicy("BLEED_BO" if mkt_med < 0.0 else "BREAKOUT", bo_fn),
                )
            elif mkt_med >= 0.0:
                ldr = [c for c in pool if self._qualifies_leader(c)]
                pol = (
                    _RegimePolicy("BULL_LEADER", ldr_fn)
                    if mkt_med >= 1.0
                    else _RegimePolicy("MILD_LEADER", ldr_fn)
                )
                selected = self._rank_and_finalize([(ldr, 2)], pol)
            else:
                selected = []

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
