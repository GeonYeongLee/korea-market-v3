"""
KRX-Only Regular-Open Panic Mean-Reversion Scanner (`PB1_KRX_0902`, v4 Lego Block).
Selects non-NXT stocks in bull regime (`prev_ks_trend >= 0`) with `prev_5d_ret <= -6%`,
`opening_gap <= -4%`, `open >= 2,000 KRW`, `change_pct < 26%`, and `09:00~09:01`
turnover rank <= 100, evaluated strictly at `09:02`.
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


class KrxOpenPanicScannerV4(IScannerComponent):
    """Causal `09:02` cross-sectional scanner for `krx_open_panic_mr`."""

    name: str = "krx_open_panic_scanner"
    uses_screener: bool = True

    def __init__(
        self,
        scan_time: time = time(9, 2),
        max_opening_gap_pct: float = -4.0,
        max_prev_5d_ret: float = -6.0,
        max_turnover_rank: int = 100,
        max_change_pct: float = 26.0,
        min_price: float = 2_000.0,
        max_universe_size: int = 2,
        bull_only: bool = True,
        min_ks_trend: float = 0.0,
        skip_late_open: bool = True,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.scan_time = scan_time
        self.start_time = scan_time
        self.end_time = scan_time
        self.max_opening_gap_pct = float(max_opening_gap_pct)
        self.max_prev_5d_ret = float(max_prev_5d_ret)
        self.max_turnover_rank = max(1, int(max_turnover_rank))
        self.screener_max_candidates = self.max_turnover_rank
        self.max_change_pct = float(max_change_pct)
        self.min_price = float(min_price)
        self.max_universe_size = max(1, int(max_universe_size))
        self.bull_only = bool(bull_only)
        self.min_ks_trend = float(min_ks_trend)
        self.skip_late_open = bool(skip_late_open)
        self.execution_mode: ExecutionMode = execution_mode

        self._disabled_today: bool = False
        self._prev_ks_trend: float | None = None
        self._watchlist_p5d: dict[str, float] = {}
        self._prev_nxt_map: dict[str, bool | None] = {}

    def note_market_regime(self, prev_ks_trend: float | None) -> None:
        """Records strictly causal t-1 KOSPI 20d mean opening gap fraction."""
        self._prev_ks_trend = None if prev_ks_trend is None else float(prev_ks_trend)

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
        self._watchlist_p5d.clear()
        self._prev_nxt_map.clear()
        self._prev_ks_trend = None
        self._disabled_today = bool(self.skip_late_open and market_open_time > time(9, 0))
        if self._disabled_today or not features:
            return
        for sym, feat in features.items():
            pnxt = feat.is_prev_nxt_active if feat.is_prev_nxt_active is not None else feat.is_nxt_eligible
            self._prev_nxt_map[sym] = pnxt
            p5d = float(feat.prev_5d_ret)
            if p5d != 0.0 and p5d <= self.max_prev_5d_ret and pnxt is not True:
                self._watchlist_p5d[sym] = p5d

    def requested_extra_symbols(self) -> set[str]:
        """No out-of-rank extra lookups: only Top-100 turnover stocks qualify."""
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
        """Permutation-invariant deterministic ranking (deepest opening gap first)."""
        if self._disabled_today or not candidates:
            return []
        if self.bull_only and (
            self._prev_ks_trend is None or self._prev_ks_trend < self.min_ks_trend
        ):
            return []

        eligible: list[tuple[float, str, ScreenerCandidate]] = []
        for cand in candidates:
            if cand.turnover_rank <= 0 or cand.turnover_rank > self.max_turnover_rank:
                continue
            if cand.day_open < self.min_price or cand.prev_close <= 0.0 or cand.current_price <= 0.0:
                continue
            if cand.current_price >= krx_upper_limit_price(cand.prev_close):
                continue
            if cand.change_pct >= self.max_change_pct:
                continue

            pnxt = cand.metadata.get("is_prev_nxt_active")
            if pnxt is None:
                pnxt = self._prev_nxt_map.get(cand.symbol, cand.is_nxt_eligible)
            if pnxt is True:
                continue

            opening_gap = (cand.day_open / cand.prev_close - 1.0) * 100.0
            if opening_gap > self.max_opening_gap_pct:
                continue

            p5d = cand.metadata.get("prev_5d_ret")
            if p5d is None or float(p5d) == 0.0:
                p5d = self._watchlist_p5d.get(cand.symbol)
            if p5d is None or float(p5d) == 0.0 or float(p5d) > self.max_prev_5d_ret:
                continue

            cand.metadata["prev_5d_ret"] = float(p5d)
            cand.metadata["opening_gap"] = opening_gap
            cand.metadata["is_prev_nxt_active"] = False
            eligible.append((opening_gap, cand.symbol, cand))

        eligible.sort(key=lambda item: (item[0], item[1]))
        return [item[2] for item in eligible[: self.max_universe_size]]
